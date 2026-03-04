#!/usr/bin/env python3
"""Sync Kafka ACLs to the desired state defined in acls-map.yaml."""

import argparse
import yaml
from confluent_kafka.admin import (
    AdminClient,
    AclBinding,
    AclBindingFilter,
    AclOperation,
    AclPermissionType,
    ResourcePatternType,
    ResourceType,
)

# ── Connection ────────────────────────────────────────────────────────────────

KAFKA_CONFIG = {
    "bootstrap.servers": "localhost:29092",
    "security.protocol": "SASL_PLAINTEXT",
    "sasl.mechanism": "SCRAM-SHA-512",
    "sasl.username": "admin",
    "sasl.password": "admin-secret",
}

# ── Lookup tables ─────────────────────────────────────────────────────────────

RESOURCE_TYPES = {
    "topics":  ResourceType.TOPIC,
    "groups":  ResourceType.GROUP,
    "cluster": ResourceType.BROKER,   # confluent-kafka calls the CLUSTER resource type BROKER
}

OPERATIONS = {
    "READ":             AclOperation.READ,
    "WRITE":            AclOperation.WRITE,
    "CREATE":           AclOperation.CREATE,
    "DELETE":           AclOperation.DELETE,
    "ALTER":            AclOperation.ALTER,
    "DESCRIBE":         AclOperation.DESCRIBE,
    "CLUSTER_ACTION":   AclOperation.CLUSTER_ACTION,
    "DESCRIBE_CONFIGS": AclOperation.DESCRIBE_CONFIGS,
    "ALTER_CONFIGS":    AclOperation.ALTER_CONFIGS,
    "IDEMPOTENT_WRITE": AclOperation.IDEMPOTENT_WRITE,
    "ALL":              AclOperation.ALL,
}

PATTERNS = {
    "LITERAL":  ResourcePatternType.LITERAL,
    "PREFIXED":  ResourcePatternType.PREFIXED,
}

# ── Core logic ────────────────────────────────────────────────────────────────

def acl_key(acl: AclBinding) -> tuple:
    """Hashable identity for an AclBinding — used for set arithmetic."""
    return (
        acl.restype,
        acl.name,
        acl.resource_pattern_type,
        acl.principal,
        acl.host,
        acl.operation,
        acl.permission_type,
    )


def build_acls(acls_map: dict) -> list[AclBinding]:
    """Turn the YAML structure into a flat list of AclBinding objects."""
    bindings = []

    for username, resources in acls_map.items():
        principal = f"User:{username}"

        for resource_key, entries in resources.items():
            res_type = RESOURCE_TYPES[resource_key]

            for entry in entries:
                # Cluster ACLs have a fixed resource name; others read from YAML
                if resource_key == "cluster":
                    name, pattern = "kafka-cluster", ResourcePatternType.LITERAL
                else:
                    name    = entry["name"]
                    pattern = PATTERNS[entry["pattern"]]

                for op_name in entry["ops"]:
                    bindings.append(AclBinding(
                        restype=res_type,
                        name=name,
                        resource_pattern_type=pattern,
                        principal=principal,
                        host="*",
                        operation=OPERATIONS[op_name],
                        permission_type=AclPermissionType.ALLOW,
                    ))

    return bindings


def fetch_actual_acls(admin: AdminClient) -> list[AclBinding]:
    """Return all ACLs currently stored in Kafka."""
    wildcard = AclBindingFilter(
        restype=ResourceType.ANY,
        name=None,
        resource_pattern_type=ResourcePatternType.ANY,
        principal=None,
        host=None,
        operation=AclOperation.ANY,
        permission_type=AclPermissionType.ANY,
    )
    print(admin.describe_acls(wildcard).result())
    return admin.describe_acls(wildcard).result()


def _label(acl: AclBinding) -> str:
    return (
        f"{acl.restype.name} {acl.name} "
        f"{acl.operation.name} → {acl.principal}"
    )


def sync_acls(desired: list[AclBinding], dry_run: bool = False) -> None:
    """Reconcile Kafka ACLs to exactly match *desired*."""
    admin = AdminClient(KAFKA_CONFIG)
    actual = fetch_actual_acls(admin)

    desired_map = {acl_key(a): a for a in desired}
    actual_map  = {acl_key(a): a for a in actual}

    to_add    = [desired_map[k] for k in desired_map if k not in actual_map]
    to_delete = [actual_map[k]  for k in actual_map  if k not in desired_map]
    unchanged = len(desired_map) - len(to_add)

    prefix = "[DRY RUN] " if dry_run else ""

    # ── Report ────────────────────────────────────────────────────────────────
    for acl in to_add:
        print(f"  + {prefix}{_label(acl)}")
    for acl in to_delete:
        print(f"  - {prefix}{_label(acl)}")
    if unchanged:
        print(f"  (unchanged: {unchanged})")

    if not to_add and not to_delete:
        print("Already in sync — nothing to do.")
        return

    if dry_run:
        print(f"\nDry run: {len(to_add)} to add, {len(to_delete)} to delete.")
        return

    # ── Apply ─────────────────────────────────────────────────────────────────
    ok = fail = 0

    if to_add:
        for acl, future in admin.create_acls(to_add).items():
            try:
                future.result()
                ok += 1
            except Exception as exc:
                print(f"  ERROR adding {_label(acl)}: {exc}")
                fail += 1

    if to_delete:
        print(to_delete)
        filters = [
            AclBindingFilter(
                restype=a.restype,
                name=a.name,
                resource_pattern_type=a.resource_pattern_type,
                principal=a.principal,
                host=a.host,
                operation=a.operation,
                permission_type=a.permission_type,
            )
            for a in to_delete
        ]
        for f, future in admin.delete_acls(filters).items():
            try:
                future.result()
                ok += 1
            except Exception as exc:
                print(f"  ERROR deleting filter {f}: {exc}")
                fail += 1

    print(f"\n{ok} changed, {fail} failed.")


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(
        description="Sync Kafka ACLs to the desired state in a YAML file."
    )
    parser.add_argument(
        "yaml_file",
        nargs="?",
        default="acls-map.yaml",
        help="Path to the ACL map YAML (default: acls-map.yaml)",
    )
    parser.add_argument(
        "-n", "--dry-run",
        action="store_true",
        help="Print what would change without modifying Kafka",
    )
    args = parser.parse_args()

    with open(args.yaml_file) as f:
        acls_map = yaml.safe_load(f)

    print(f"Syncing ACLs from '{args.yaml_file}'…\n")
    desired = build_acls(acls_map)
    sync_acls(desired, dry_run=args.dry_run)


if __name__ == "__main__":
    main()
