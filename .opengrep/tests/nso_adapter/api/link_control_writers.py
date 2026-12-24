# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
from nso_adapter.core import failover
from nso_adapter.core import onboarding as lifecycle
from nso_adapter.core.failover import upsert_failover_ips as store_addresses
from nso_adapter.core.onboarding import offboard_device, rekey_device, set_scope


async def update_scope(db, device, body):
    # ruleid: nso-link-control-writer
    await set_scope(db, device, body.attributes)
    # ruleid: nso-link-control-writer
    await store_addresses(db, device, body.primary_ip, body.oob_ip)


async def patch_device(db, device, body):
    # ruleid: nso-link-control-writer
    await rekey_device(db, device, body.nso_instance, body.nso_device_name)
    # ruleid: nso-link-control-writer
    await lifecycle.rekey_device(db, device, None, body.nso_device_name)


async def scheduled_scope_reconcile(db, device, record):
    # ruleid: nso-link-control-writer
    await failover.upsert_failover_ips(db, device, record.primary_ip, record.oob_ip)


async def offboard_by_id(db, device):
    # ruleid: nso-link-control-writer
    await offboard_device(db, device)
    # ruleid: nso-link-control-writer
    await lifecycle.offboard_device(db, device)


async def set_scope_is_defined_here(db, device, attributes):
    # ok: nso-link-control-writer
    return len(attributes)


async def teardown_device(db, device):
    # ruleid: nso-link-control-writer
    await offboard_device(db, device)
