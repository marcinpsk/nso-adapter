# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>


async def offboard_device(db, device):
    # ok: nso-link-control-writer-onboarding
    return device


async def teardown_device(db, device):
    # ok: nso-link-control-writer-onboarding
    await offboard_device(db, device)
    # ruleid: nso-link-control-writer-onboarding
    await set_scope(db, device, {})
    # ruleid: nso-link-control-writer-onboarding
    await rekey_device(db, device, None, "renamed")
    # ruleid: nso-link-control-writer-onboarding
    await upsert_failover_ips(db, device, None, None)


async def sweep_orphans(db, device):
    # ruleid: nso-link-control-writer-onboarding
    await offboard_device(db, device)


class Lifecycle:
    async def teardown_device(self, db, device):
        # ruleid: nso-link-control-writer-onboarding
        await offboard_device(db, device)


async def reap(db, device):
    async def teardown_device():
        # ruleid: nso-link-control-writer-onboarding
        await offboard_device(db, device)
