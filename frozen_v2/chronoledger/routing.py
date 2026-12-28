"""Static routing. No use of randomized Python hashes in persisted identifiers."""

from types import MappingProxyType

from .types import CrossPartitionError, UnknownTenantError, ValidationError


def identifier(value, field):
    if not isinstance(value, str) or not value.strip():
        raise ValidationError(f"{field} must be a non-empty string")
    return value


def require_integer(value, field, minimum=0):
    if type(value) is not int or value < minimum:
        raise ValidationError(f"{field} must be an integer >= {minimum}")
    return value


class RoutingTable:
    def __init__(self, partitions: dict[str, str]):
        if not isinstance(partitions, dict) or not partitions:
            raise ValidationError("Expected a non-empty tenant map")
        routes = {}
        tenants = {}
        for tenant, partition in partitions.items():
            identifier(tenant, "tenant")
            identifier(partition, "partition")
            routes[tenant] = partition
            tenants.setdefault(partition, []).append(tenant)
        self.routes = MappingProxyType(routes)
        self.tenants = MappingProxyType(
            {partition: tuple(sorted(names)) for partition, names in tenants.items()}
        )
        self.partitions = tuple(sorted(tenants))

    def partition_for(self, tenant: str) -> str:
        if not isinstance(tenant, str) or tenant not in self.routes:
            raise UnknownTenantError(f"Unknown tenant {tenant!r}")
        return self.routes[tenant]

    def partition(self, partition_id: str) -> str:
        if not isinstance(partition_id, str) or partition_id not in self.tenants:
            raise ValidationError(f"Unknown partition {partition_id!r}")
        return partition_id

    def resolve(self, tenant_or_partition: str) -> str:
        if isinstance(tenant_or_partition, str) and tenant_or_partition in self.routes:
            return self.partition_for(tenant_or_partition)
        return self.partition(tenant_or_partition)

    def select(self, partition_id: str | None):
        if partition_id is None:
            return self.partitions
        return (self.partition(partition_id),)

    def check_destination(self, tenant, dst_tenant):
        self.partition_for(tenant)
        if dst_tenant is not None and tenant != dst_tenant:
            raise CrossPartitionError("Transfers must stay within one tenant")
