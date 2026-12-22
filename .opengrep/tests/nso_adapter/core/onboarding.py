# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Marcin Zieba <marcinpsk@gmail.com>


async def offboard_device(db, device):
    # ok: nso-link-control-writer
    return device


async def teardown_device(db, device):
    # ok: nso-link-control-writer
    await offboard_device(db, device)


async def sweep_orphans(db, device):
    # ruleid: nso-link-control-writer
    await offboard_device(db, device)
