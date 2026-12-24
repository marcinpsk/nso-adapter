# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>
from nso_adapter.core import onboarding
from nso_adapter.core.failover import upsert_failover_ips
from nso_adapter.core.onboarding import offboard_device, rekey_device, set_scope


async def _apply_bind(db, device, request):
    # ok: nso-link-control-writer
    await rekey_device(db, device, request.nso_instance, request.nso_device_name)
    # ok: nso-link-control-writer
    await set_scope(db, device, ["description"])
    # ok: nso-link-control-writer
    await upsert_failover_ips(db, device, None, None)
    # ok: nso-link-control-writer
    await onboarding.set_scope(db, device, [])


async def _retire_effect(db, owner):
    # ok: nso-link-control-writer
    await offboard_device(db, owner)
