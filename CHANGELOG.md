# CHANGELOG

<!-- version list -->

## v2.0.2 (2026-12-28)

### Bug Fixes

- **recovery**: Accept a typed contributor record as a logical identity
  ([#1970](https://github.com/marcinpsk/nso-adapter/pull/1970),
  [`64d31f1`](https://github.com/marcinpsk/nso-adapter/commit/64d31f1f091317b1b406b920b0f2c8eb72388f12))

- **recovery**: Contain an over-deep classification and an unreadable generation authority
  ([#1970](https://github.com/marcinpsk/nso-adapter/pull/1970),
  [`61b265e`](https://github.com/marcinpsk/nso-adapter/commit/61b265ead6c0c4ce50868925adbb8d03e4aaa250))

- **recovery**: End an attempt with unreadable stored evidence alone
  ([`b23c5db`](https://github.com/marcinpsk/nso-adapter/commit/b23c5dbb23041e1d847201f919c6e33724baad2d))

- **recovery**: Keep the row fence of a failed attribution, and store only an object as
  classification ([#1970](https://github.com/marcinpsk/nso-adapter/pull/1970),
  [`27e4e8e`](https://github.com/marcinpsk/nso-adapter/commit/27e4e8e584b2b9c8482cf0a298301c87327c431e))

- **recovery**: Refuse a wrong interface proof and an operation plane in a stored fragment
  ([#1970](https://github.com/marcinpsk/nso-adapter/pull/1970),
  [`f691456`](https://github.com/marcinpsk/nso-adapter/commit/f6914564bb32a1a267ac7c06a7e2272efe6a9a91))

- **recovery**: Refuse each wrong container shape of a stored document
  ([`a3072b9`](https://github.com/marcinpsk/nso-adapter/commit/a3072b92cf3c4e1abfcfc3e2dc2b266680dc0cfb))

- **recovery**: Treat an attempt deleted before its lock as lost ownership
  ([`708d643`](https://github.com/marcinpsk/nso-adapter/commit/708d643f757a8d6e120b48eec80f7a29fd860062))

- **recovery**: Treat an attempt deleted before its lock as lost ownership
  ([`8eed360`](https://github.com/marcinpsk/nso-adapter/commit/8eed36007f83f43affafba0e15b07dd767c13694))

- **refusal**: Identify stored refusals by message id
  ([`e5be3af`](https://github.com/marcinpsk/nso-adapter/commit/e5be3af1f038dae68ae5bd0b4535f6ccf728a3a7))

- **store**: Contain three more stored-evidence defects per attempt
  ([`2e7dd5d`](https://github.com/marcinpsk/nso-adapter/commit/2e7dd5d826a1b4b725414e1612722ea5cd9a580c))

### Chores

- **ci**: Bump https://github.com/astral-sh/ruff-pre-commit
  ([`b6e44df`](https://github.com/marcinpsk/nso-adapter/commit/b6e44df8bbc6e91af8f48268eb4fe114b735741d))

- **deps**: Bump the python-minor-patch group across 1 directory with 8 updates
  ([`dc52734`](https://github.com/marcinpsk/nso-adapter/commit/dc527347237e612af61b16a85ed9877976324332))

- **deps**: Bump types-pyyaml from 6.0.12.20261206 to 6.0.12.20261220
  ([`f44edb0`](https://github.com/marcinpsk/nso-adapter/commit/f44edb05dea090134b760d7b5734b28ac7c60218))

### Testing

- **link**: Remove the races between a lock poll and a short time limit
  ([`85b387c`](https://github.com/marcinpsk/nso-adapter/commit/85b387cf094f062179161939d1bbf77e0bfc5e88))


## v2.0.1 (2026-12-26)


## v2.0.0 (2026-12-24)

### Bug Fixes

- **api**: Read the device inventory and its link keys from one snapshot
  ([`9332d32`](https://github.com/marcinpsk/nso-adapter/commit/9332d32e7d036e13a7d9ec239e88029ad0fba932))

- **link**: End a cancelled effect explicitly, not by a statement bound
  ([`37518ca`](https://github.com/marcinpsk/nso-adapter/commit/37518cabc81d25bb299e67876fe4576fad7f385a))

- **link**: Hold the request budget from the replay read to the commit
  ([`0bb452f`](https://github.com/marcinpsk/nso-adapter/commit/0bb452ff9ed839a6bfa5f5e7498c803064cd2a66))

- **link**: Log the restart SQLSTATE, bound the release, refuse TRUNCATE
  ([`faf4b8f`](https://github.com/marcinpsk/nso-adapter/commit/faf4b8fe722952993d0eb7a97d0d8e3f22165e6d))

- **link**: Make the explicit backend cancel best effort
  ([`253dc51`](https://github.com/marcinpsk/nso-adapter/commit/253dc51d9eeee0c05c1b265d430483a07b03ba42))

- **link**: Never cancel a claim attempt, and bound the end of each pass
  ([`cf002ef`](https://github.com/marcinpsk/nso-adapter/commit/cf002ef5f241388effac73df9078da6ffff848df))

- **link**: Never cancel the backend of a connection back in the pool
  ([`67a3340`](https://github.com/marcinpsk/nso-adapter/commit/67a33400bc0ef1959179395e5da531ea27be3e5a))

- **link**: Never strand a link claim behind a cancelled effect
  ([`ea2d6d0`](https://github.com/marcinpsk/nso-adapter/commit/ea2d6d093cb38e2e0b53b99acf9df5c11be15a09))

- **link**: Refuse the commit of an effect that resumed after the budget
  ([`42aa900`](https://github.com/marcinpsk/nso-adapter/commit/42aa900fa6e1d8f9004796ccc506f8daf8790abb))

- **link**: Release a claim that committed under a cancelled acquisition
  ([`fc37c3c`](https://github.com/marcinpsk/nso-adapter/commit/fc37c3cc5b1605a0133b9e9557986d1736f3f0a0))

- **link**: Restart on transient refusals and bound one request
  ([`d5e3b70`](https://github.com/marcinpsk/nso-adapter/commit/d5e3b7014ac6e18c0c4b3e1125b2877fe6e9841d))

- **link**: Roll back a failed effect inside the request budget
  ([`a50bb6d`](https://github.com/marcinpsk/nso-adapter/commit/a50bb6d86a23cf980e6446be155c28acd4018ae8))

- **link**: Treat a refused cancel connection as a failed cancel
  ([`8dbbcc3`](https://github.com/marcinpsk/nso-adapter/commit/8dbbcc3c30afcef64717acd19c40883a225e8915))

- **opengrep**: Exempt only offboard_device inside teardown_device
  ([`9f2839c`](https://github.com/marcinpsk/nso-adapter/commit/9f2839cc4e22742f35ccdf5593411447250ad1a4))

- **opengrep**: Exempt teardown_device only in core/onboarding.py
  ([`58e4478`](https://github.com/marcinpsk/nso-adapter/commit/58e4478ff59c1f6190ab3d22516187e60e2559f5))

- **opengrep**: Name the claimed teardown in the link writer message
  ([`cf1596c`](https://github.com/marcinpsk/nso-adapter/commit/cf1596cd654776e75e8c9ca4abf03ebc7be2aee7))

- **opengrep**: Report a nested or class-method teardown_device offboard
  ([`7b82fc1`](https://github.com/marcinpsk/nso-adapter/commit/7b82fc1701526d6fe31cb8805b457ca316a62cca))

- **store**: Index the refresh pointer attempt so long histories retire
  ([`b256ace`](https://github.com/marcinpsk/nso-adapter/commit/b256aceb929ec78feac843b1bdcfed96875861be))

- **store**: Never delete a link fence and guard offboard callers
  ([`2fbd344`](https://github.com/marcinpsk/nso-adapter/commit/2fbd344ff44d9a5579ec88a89335fd3a4ca13597))

### Chores

- **ci**: Bump https://github.com/astral-sh/ruff-pre-commit
  ([`89ca6e3`](https://github.com/marcinpsk/nso-adapter/commit/89ca6e39fd42999348f3256cbb9904454f8d5514))

- **deps**: Bump the python-minor-patch group with 3 updates
  ([`4bc7d69`](https://github.com/marcinpsk/nso-adapter/commit/4bc7d69954a6ab08003f79dad0ff822ce5cdad60))

- **deps**: Drop the asyncpg unused-dependency exemption now that link imports it
  ([`51671c4`](https://github.com/marcinpsk/nso-adapter/commit/51671c4c8b08ab8ad9934ce077c14537cecf4124))

- **opengrep**: Allow control writes only in the link transaction
  ([`e3268f8`](https://github.com/marcinpsk/nso-adapter/commit/e3268f854b5cc05aa61ded0d03af21a421e147b7))

### Documentation

- Name the cancel connection in the link duration assumption
  ([`24acef5`](https://github.com/marcinpsk/nso-adapter/commit/24acef5844ec16f0a8ce117a2a1fab99e2bbf61d))

- Point the rekey guidance at the link PUT
  ([`aee6c2b`](https://github.com/marcinpsk/nso-adapter/commit/aee6c2bcdf3736395cea9a75a8b4f273b24e8177))

- Remove stale references to the old link path
  ([`8b8a6e3`](https://github.com/marcinpsk/nso-adapter/commit/8b8a6e3789509aee6ee535cbcd1c8e986e4641be))

- **link**: Say in the module docstring that a claim attempt is left to finish
  ([`2e84238`](https://github.com/marcinpsk/nso-adapter/commit/2e842389e421c3ca266553003b02a88879b6fdd2))

- **link**: State that a stale retirement does not retire N
  ([`6474f65`](https://github.com/marcinpsk/nso-adapter/commit/6474f650ea22120622516ef6fa3350d02fe56a72))

### Features

- Replace the plugin link path with one fenced link transaction
  ([`777cab3`](https://github.com/marcinpsk/nso-adapter/commit/777cab379f0dd725f743f544f9d3e80e25ab0800))

- **store**: Add the link fences and the device control link sequence
  ([`43b4438`](https://github.com/marcinpsk/nso-adapter/commit/43b4438fe7be011e140a9bd63361d8784258e0f2))

### Testing

- Hold the catalog lock without superuser rights
  ([`95923ad`](https://github.com/marcinpsk/nso-adapter/commit/95923ad30630c1e0a1b9cb0ee51ba774b7a06d8a))

- Ignore catalog row locks in the preflight lock probe
  ([`4e37cc7`](https://github.com/marcinpsk/nso-adapter/commit/4e37cc7df5b4d722ba96388a3c425bcd0df5ff6c))

- **docs**: Check every method in a combined endpoint mention
  ([`b8eb603`](https://github.com/marcinpsk/nso-adapter/commit/b8eb603438ab28d50859e22af0f2da0095790053))

- **docs**: Match HEAD and OPTIONS in an endpoint mention
  ([`b08729a`](https://github.com/marcinpsk/nso-adapter/commit/b08729ae24def6c7dc568f18ad1c4769df773d85))

- **docs**: Take the endpoint mention methods from http.HTTPMethod
  ([`837b1db`](https://github.com/marcinpsk/nso-adapter/commit/837b1db6d2f0329023326417cbd65e1afc8a1da7))

- **link**: End the lock-wait probe transaction between polls
  ([`a4888d5`](https://github.com/marcinpsk/nso-adapter/commit/a4888d5c67e6717f280e7174bcd24d4a7837574f))

- **link**: Give the concurrency timing checks load-safe margins
  ([`c85396b`](https://github.com/marcinpsk/nso-adapter/commit/c85396b0622a2bce0fd3543c362e79a0700d9409))

- **link**: Measure the shared budget from the observed replay-read wait
  ([`902381c`](https://github.com/marcinpsk/nso-adapter/commit/902381cd8329fb18d5f1ebaf8487c7e53e656bbc))

- **link**: Pin the bound of a cancel call that stalls mid-statement
  ([`0f76307`](https://github.com/marcinpsk/nso-adapter/commit/0f76307595f6034fbc559df8127a98b65b8df289))

- **link**: Stall the rollback after a lock timeout in the effect
  ([`c363e78`](https://github.com/marcinpsk/nso-adapter/commit/c363e78c7952dfd4774e2198e8c377bad683f819))

- **link**: Start the cancel-path budget when the effect starts
  ([`a9a1a08`](https://github.com/marcinpsk/nso-adapter/commit/a9a1a087c209e0f1b01ee5ba287773bc42cf5ac0))

- **link**: Wait for claim contention instead of a fixed sleep
  ([`944f015`](https://github.com/marcinpsk/nso-adapter/commit/944f0158b40a475ec0487a7ec5b95cd68da3e464))

### Breaking Changes

- Remove the plugin onboard path of POST /api/v1/devices, PATCH /api/v1/devices/{id}, PUT
  /api/v1/devices/{id}/scope, POST /api/v1/devices/{id}/sync-notify, and the scheduler scope
  reconcile with its scope and address writes and its offboard of absent devices.


## v1.21.1 (2026-12-22)

### Bug Fixes

- **ci**: Run the PR title check on pull_request
  ([`612b2e5`](https://github.com/marcinpsk/nso-adapter/commit/612b2e5719bc1d3c1a1e3d1bd2ff01fd54cb5180))

- **ci**: Test on the image's Python 3.15 and drop the CI certificate flag
  ([`a30a062`](https://github.com/marcinpsk/nso-adapter/commit/a30a062a92f1871c1488060132ff8f89d0077638))

### Chores

- **ci**: Bump amannn/action-semantic-pull-request
  ([`8415841`](https://github.com/marcinpsk/nso-adapter/commit/8415841808994c15f518f596c7416612fa37cc99))

- **ci**: Bump astral-sh/setup-uv
  ([`905a2be`](https://github.com/marcinpsk/nso-adapter/commit/905a2bede119b52352a1f39af1ebdab669a94286))

- **ci**: Bump https://github.com/astral-sh/ruff-pre-commit
  ([`6ea3b96`](https://github.com/marcinpsk/nso-adapter/commit/6ea3b96a4c5dc9f60473feb315a761f40e3df977))

- **ci**: Bump https://github.com/astral-sh/ruff-pre-commit
  ([`3afd4b5`](https://github.com/marcinpsk/nso-adapter/commit/3afd4b5d9ab5ea9f5edda32bbc4504d9c004e504))

- **ci**: Bump https://github.com/astral-sh/ruff-pre-commit
  ([`bebddee`](https://github.com/marcinpsk/nso-adapter/commit/bebddee5002d5a27685a3554a79131c73fa38b9b))

- **ci**: Bump the actions group with 2 updates
  ([`8a3140d`](https://github.com/marcinpsk/nso-adapter/commit/8a3140dcccab5cd8a879de0e3121bdd649539fdf))

- **ci**: Bump the actions group with 2 updates
  ([`d92d385`](https://github.com/marcinpsk/nso-adapter/commit/d92d3855ff3db3952b17715a2904ca6e715e0f96))

- **deps**: Bump filelock from 4.2.1 to 4.3.0
  ([`6c35327`](https://github.com/marcinpsk/nso-adapter/commit/6c35327ef1400f4d43a8ed88a33b55805c4c192b))

- **deps**: Bump httptools to 0.9.0 and uvloop to 0.23.0
  ([`b4afc46`](https://github.com/marcinpsk/nso-adapter/commit/b4afc46069e64996621ab2f847852bf57e939bc3))

- **deps**: Bump opentelemetry-api from 1.45.1 to 1.45.2
  ([`a382c49`](https://github.com/marcinpsk/nso-adapter/commit/a382c497af52820caf9408c7d5a342b76e1232c3))

- **deps**: Bump opentelemetry-api to 1.45.2
  ([`23db481`](https://github.com/marcinpsk/nso-adapter/commit/23db481d97ffa60ad4fe1b5ee8c1685cc23c8e57))

- **deps**: Bump packaging
  ([`51e84d0`](https://github.com/marcinpsk/nso-adapter/commit/51e84d024dcc387936a828675755d7dc3c049949))

- **deps**: Bump postgres from 18-alpine to 19-alpine
  ([`e29ede2`](https://github.com/marcinpsk/nso-adapter/commit/e29ede2f3bbd006b6e75ddc96daebc2f8b8c9925))

- **deps**: Bump python from 3.14-slim to 3.15-slim
  ([`ac96d07`](https://github.com/marcinpsk/nso-adapter/commit/ac96d0738428df36f25f84f71a110c914f167fe4))

- **deps**: Bump the python-minor-patch group across 1 directory with 5 updates
  ([`b776b6a`](https://github.com/marcinpsk/nso-adapter/commit/b776b6add0de1b8673a89027c953192701a34baf))

- **deps**: Bump the python-minor-patch group with 2 updates
  ([`6710085`](https://github.com/marcinpsk/nso-adapter/commit/671008545ed79ccc23ef2f1deba66cb5679ab598))

- **deps**: Bump the python-minor-patch group with 4 updates
  ([`6d27347`](https://github.com/marcinpsk/nso-adapter/commit/6d27347e49c6d1394da0d9c6f70795c1ae9220b7))

- **deps**: Bump the python-minor-patch group with 4 updates
  ([`f713541`](https://github.com/marcinpsk/nso-adapter/commit/f71354114aae39d283e4eccd3948090d15edfd33))

- **deps**: Bump types-pyyaml from 6.0.12.20261030 to 6.0.12.20261103
  ([`34c0599`](https://github.com/marcinpsk/nso-adapter/commit/34c0599e4612e993ae3d6725177fdc1a955804a3))

- **deps**: Bump types-pyyaml from 6.0.12.20261103 to 6.0.12.20261113
  ([`a4f43a0`](https://github.com/marcinpsk/nso-adapter/commit/a4f43a07d5c4edde22ca5b4b9de202a54c569bd8))

- **deps**: Bump types-pyyaml from 6.0.12.20261113 to 6.0.12.20261122
  ([`faefd4e`](https://github.com/marcinpsk/nso-adapter/commit/faefd4e3b85e80ffcd7ecb2a5d86d98f76e6b872))

- **deps**: Bump types-pyyaml from 6.0.12.20261122 to 6.0.12.20261206
  ([`39e2f32`](https://github.com/marcinpsk/nso-adapter/commit/39e2f32b9f1db4a25c7d821a227ff1ef0b6ead09))

### Testing

- **ci**: Detect pull_request_target under a quoted on key
  ([`bb47b3e`](https://github.com/marcinpsk/nso-adapter/commit/bb47b3ea5c6ff785f7f87ce48edb1033fc463bf8))


## v1.21.0 (2026-11-12)

### Bug Fixes

- **errors**: Map operator-correctable delivery refusals to typed 409s in one place
  ([`ccb7c36`](https://github.com/marcinpsk/nso-adapter/commit/ccb7c36b79b5dfb7f1596169e2275b6324889c9e))

- **preflight**: Compare desired revisions before the candidate delivery probe
  ([`8843189`](https://github.com/marcinpsk/nso-adapter/commit/884318923ddd2993eaafd76131908a2746f56509))

- **preflight**: Fail the candidate delivery probe on moved revisions and refusals
  ([`1287af1`](https://github.com/marcinpsk/nso-adapter/commit/1287af16030457716b262e9922d29fd5be993978))

- **preflight**: Report an interface proof conflict as a failed delivery probe
  ([`fe9e36a`](https://github.com/marcinpsk/nso-adapter/commit/fe9e36aee586738b7188bed46cecd6e6fcfa6b7e))

### Chores

- **ci**: Bump astral-sh/setup-uv
  ([`96af318`](https://github.com/marcinpsk/nso-adapter/commit/96af3185059715894c81ef49d91e89d3a62a8e72))

- **ci**: Bump https://github.com/astral-sh/ruff-pre-commit
  ([`d8360b1`](https://github.com/marcinpsk/nso-adapter/commit/d8360b1baee83e74a284b7d437555bd39ba13eeb))

- **ci**: Bump https://github.com/compilerla/conventional-pre-commit
  ([`26375d8`](https://github.com/marcinpsk/nso-adapter/commit/26375d8971b51857745c2259a067fdc3cb15a03f))

- **deps**: Bump pytest-asyncio from 1.4.1 to 1.4.1.post1
  ([`2605c1e`](https://github.com/marcinpsk/nso-adapter/commit/2605c1e474e19aef5aeb6cc49fb20fcba7e48e53))

- **deps**: Bump the python-minor-patch group with 3 updates
  ([`77ef700`](https://github.com/marcinpsk/nso-adapter/commit/77ef7005c3329d9a6bf0c015c25ffd2977d5764b))

- **deps**: Bump the python-minor-patch group with 4 updates
  ([`703442f`](https://github.com/marcinpsk/nso-adapter/commit/703442fd9bcc95ff2c348365e1599f83263ae8dc))

- **deps**: Bump types-pyyaml from 6.0.12.20260906 to 6.0.12.20261030
  ([`0a641c7`](https://github.com/marcinpsk/nso-adapter/commit/0a641c7a3a176be1196b68947192b19d40a99e1d))

### Documentation

- **errors**: State that an AS refusal of a replay keeps the earlier receipt
  ([`e694b8d`](https://github.com/marcinpsk/nso-adapter/commit/e694b8d19e608afbef59b3930add9b174f1d25bc))

- **preflight**: Limit the failed-probe statement to the typed errors
  ([`ccc0f4e`](https://github.com/marcinpsk/nso-adapter/commit/ccc0f4e6bb19ecb71a0de1f1bbb8cb931b69b132))


## v1.20.0 (2026-11-05)

### Bug Fixes

- **apply**: Refuse replay of an attempt that stored no preflight identity
  ([`c8bff0f`](https://github.com/marcinpsk/nso-adapter/commit/c8bff0fe4590adc493ba05514231abf634367f4d))

- **intent**: Refresh accepted_at on retained redistribution rows
  ([`cb8345a`](https://github.com/marcinpsk/nso-adapter/commit/cb8345afd9e11c1f2ca2554bf5b8540bf67e400f))

- **intent**: Stamp an explicit acceptance time on unchanged switching rows
  ([`a5adc4b`](https://github.com/marcinpsk/nso-adapter/commit/a5adc4beb41aa335c9cf77e0c6d7f0af0b1bd30f))

- **ospf**: Take redistribution acceptance from the instance row
  ([`1f28cd3`](https://github.com/marcinpsk/nso-adapter/commit/1f28cd30d94c1be7d92780e1654a631f292b69cb))

- **preflight**: Check the device mapping under the projection lock
  ([`76a338b`](https://github.com/marcinpsk/nso-adapter/commit/76a338b180b92ee5e86ee97bd3244a095092380f))

- **preflight**: Preview a resent networked body once
  ([`d251f51`](https://github.com/marcinpsk/nso-adapter/commit/d251f518e92b59be57d5abeeda09f6e961c1c0a9))

- **preflight**: Read a 204 dry run as no change
  ([`59450e8`](https://github.com/marcinpsk/nso-adapter/commit/59450e847ee59d53ccabc7e905f8f38f7951eebc))

- **preflight**: Reject a route-policy candidate without objects
  ([`9574dd3`](https://github.com/marcinpsk/nso-adapter/commit/9574dd3444d44b35c52c2dc91f0fa9489caa5a94))

- **preflight**: Reject route-policy candidates whose objects is not a list of objects
  ([`1bc5435`](https://github.com/marcinpsk/nso-adapter/commit/1bc5435a8abc9e381a03b00994aada22942e2301))

### Chores

- **ci**: Bump the actions group with 4 updates
  ([`16180e1`](https://github.com/marcinpsk/nso-adapter/commit/16180e1a7f14c7a1b03ad99fe2ada222689e28ae))

- **ci**: Let dependabot update pre-commit hook revisions
  ([`7b9d4d5`](https://github.com/marcinpsk/nso-adapter/commit/7b9d4d543e2595dc92ea4d7fc961c4db2f582e01))

- **deps**: Bump the python-minor-patch group with 5 updates
  ([`82d7abb`](https://github.com/marcinpsk/nso-adapter/commit/82d7abb0bf737f43ef9b25aa9d1ef968c3203487))

### Documentation

- **api-contract**: Name the stream that a baseline refusal blocks
  ([`855dc1b`](https://github.com/marcinpsk/nso-adapter/commit/855dc1b11250e33c8db0abcf3aec0295891cb037))

- **contract**: Document the apply_unexecutable refusal of apply-preflight
  ([`e8ac0e0`](https://github.com/marcinpsk/nso-adapter/commit/e8ac0e08220f35a3f3ffe6ce0d03a481daad80c4))

### Features

- **apply**: Require a preflight identity for manual Apply
  ([`3dfbf19`](https://github.com/marcinpsk/nso-adapter/commit/3dfbf19ebd842b062ae56ed0116d729ee5c24a28))

- **preflight**: Admit a manual selection by dry-run with recomposition
  ([`e0e6fb8`](https://github.com/marcinpsk/nso-adapter/commit/e0e6fb8e88e7696036a71fe43c8a0c25b74a21f3))

- **preflight**: Candidate mode for Intend admission
  ([`c8cf69f`](https://github.com/marcinpsk/nso-adapter/commit/c8cf69f625974d65a8494a9642a246a033ddf294))

- **preflight**: Plan manual Apply in a rollback-only unit of work
  ([`1ff84c9`](https://github.com/marcinpsk/nso-adapter/commit/1ff84c98d04a50f10e7d14a8fc7eb080afcbc128))

### Performance Improvements

- **preflight**: Build the candidate registry once per app
  ([`21bf540`](https://github.com/marcinpsk/nso-adapter/commit/21bf5409f18923c6040c006953b85fce3119a292))

### Testing

- **apply**: Bind the rollback test identity to its own selection
  ([`1cef175`](https://github.com/marcinpsk/nso-adapter/commit/1cef175ba81f3a2b45e3d308f2523f02a3bd3335))

- **apply**: Check state and attempt rejection after an inconclusive live input
  ([`1568f8f`](https://github.com/marcinpsk/nso-adapter/commit/1568f8f7504308e9676ce70da43178c1b5617964))

- **apply**: Drop doc-string asserts that HTTP tests already prove
  ([`0f52e4b`](https://github.com/marcinpsk/nso-adapter/commit/0f52e4b44209c83c347732698de21d3048bfe387))

- **apply**: Fail the preflight helper when a stream is blocked
  ([`fea813e`](https://github.com/marcinpsk/nso-adapter/commit/fea813eeb7fe1a30269e830173775cd1606b461e))

- **apply**: Name the unknown-device Apply test for its 404 result
  ([`105c3c1`](https://github.com/marcinpsk/nso-adapter/commit/105c3c13bba55ca5cfa5f72c9e4195b7e077cd9b))

- **preflight**: Check the result, not the fixture, for a baseline refusal
  ([`287fd77`](https://github.com/marcinpsk/nso-adapter/commit/287fd777881bbde16bcc4dd1ee99fa4f4fca231b))

- **preflight**: Compare full database rows around preflight and stale Apply
  ([`834e91f`](https://github.com/marcinpsk/nso-adapter/commit/834e91f0c22d4058e1346ecc5becbfe3e1b67365))

- **preflight**: Compare plan containers with a deep copy
  ([`db50ad0`](https://github.com/marcinpsk/nso-adapter/commit/db50ad08e4d19e0ce30d482cc94619a0aa73cf46))

- **preflight**: Compare plan guard inputs with the sender guard
  ([`fbea05b`](https://github.com/marcinpsk/nso-adapter/commit/fbea05b4422aaa79e8475d3c228ed7e747d96674))

- **preflight**: Drop RESTCONF asserts that a client-less planner cannot fail
  ([`e54efc1`](https://github.com/marcinpsk/nso-adapter/commit/e54efc1b24a04843fbf0a0ed2458c0e919f38298))

- **preflight**: Pin manual Apply of both interface streams with a backfilled binding
  ([`3291724`](https://github.com/marcinpsk/nso-adapter/commit/3291724f00ce03cf82feeeb7478f66152cbd2e56))

- **preflight**: Pin modes and skip reasons in the Apply parity tests
  ([`d33267b`](https://github.com/marcinpsk/nso-adapter/commit/d33267b50326eabb55686fc41f51695daa88e633))

- **preflight**: Pin the disturbed-context verdict and a 204 verify
  ([`f81c91c`](https://github.com/marcinpsk/nso-adapter/commit/f81c91cb73b6c38245ccf1a0b41704e5bba96a57))

- **preflight**: Prove the plan digest binds each plan field
  ([`082d743`](https://github.com/marcinpsk/nso-adapter/commit/082d743b55e8826afb5f6876d80a6e505b1c042c))

- **preflight**: Record every non-read request in the loop transport
  ([`3b2908f`](https://github.com/marcinpsk/nso-adapter/commit/3b2908f315aedb2d6c897019fa02917c6a4e523f))


## v1.19.0 (2026-10-31)

### Features

- **refusal**: Add the BGP peer family catalog id
  ([`14cc848`](https://github.com/marcinpsk/nso-adapter/commit/14cc8489ed2edf9a23598bfe8d4b498e8b7a9864))


## v1.18.0 (2026-10-31)

### Bug Fixes

- **opengrep**: Exempt a lambda-deferred default of an offloaded def
  ([`99fe7a9`](https://github.com/marcinpsk/nso-adapter/commit/99fe7a9e267f3521e4f8369198bf3106ab1373c8))

- **opengrep**: Exempt deferred calls from the default-argument rule
  ([`52ba69b`](https://github.com/marcinpsk/nso-adapter/commit/52ba69b306b511edaaf5c8f3d3a51889b922c9b8))

- **opengrep**: Exempt worker-thread calls of an offloaded def
  ([`73fa5f6`](https://github.com/marcinpsk/nso-adapter/commit/73fa5f64cc9f66bc9400344462dd4d36e3daea2a))

- **opengrep**: Limit the off-loop exemptions to deferred builder bodies
  ([`8e06c72`](https://github.com/marcinpsk/nso-adapter/commit/8e06c726e464c3b7e1be923bc456800eaa2052cd))

- **opengrep**: Reject an envelope builder in a parameter default
  ([`201cd0d`](https://github.com/marcinpsk/nso-adapter/commit/201cd0df28984521bbdb04715e4017fc18e96572))

- **opengrep**: Report a direct call of a def that run_sync offloads
  ([`f81490b`](https://github.com/marcinpsk/nso-adapter/commit/f81490b7e74984ac6e4b5bd7f07a8d44a2928960))

- **opengrep**: Report a lambda that a parameter default calls
  ([`a8b44a5`](https://github.com/marcinpsk/nso-adapter/commit/a8b44a5917ee91ef4c22a9164301948f95e154b4))

- **opengrep**: Report an offloaded def called in a parameter default
  ([`260257f`](https://github.com/marcinpsk/nso-adapter/commit/260257f0486a5b0b47e182d08437db162c1d45f6))

### Chores

- **deps**: Bump filelock from 3.29.4 to 4.2.1
  ([`09b93f2`](https://github.com/marcinpsk/nso-adapter/commit/09b93f286be01f1f7a8f97f78d726b278fb36579))

- **deps**: Bump virtualenv from 21.14.9 to 21.14.13
  ([`710baa6`](https://github.com/marcinpsk/nso-adapter/commit/710baa679ff3b80fd4cb2b81b62db52fc7ca8428))

### Documentation

- **opengrep**: State the nested-lambda limit of the offloaded-def rule
  ([`277c7a8`](https://github.com/marcinpsk/nso-adapter/commit/277c7a80bd802ac648715fdbfaf86bc76c1aa7cc))

### Features

- **refusal**: Add the LAG bundle range and BGP VRF peer family catalog ids
  ([`a7732a5`](https://github.com/marcinpsk/nso-adapter/commit/a7732a585c53ab261d3f8e77d5545aab0109f5ea))


## v1.17.1 (2026-10-29)

### Chores

- **deps**: Bump the python-minor-patch group across 1 directory with 2 updates
  ([`6545c3b`](https://github.com/marcinpsk/nso-adapter/commit/6545c3b99a678ef1c86c7cabe1004fc044f04c34))

### Testing

- Bound every test subprocess that reaches the test database
  ([`b4b9d7b`](https://github.com/marcinpsk/nso-adapter/commit/b4b9d7b47ad7fe0bbf00f525fe35c3c18e98ccab))

- **execution**: Reject a stale carrier outcome count in the settlement fixture
  ([`78b30c9`](https://github.com/marcinpsk/nso-adapter/commit/78b30c96abbaabdb9209b6dd6b3bdf931b0c3aed))


## v1.17.0 (2026-10-27)

### Bug Fixes

- **apply**: Settle a row unavailable when its read-back checked nothing
  ([`631fe62`](https://github.com/marcinpsk/nso-adapter/commit/631fe62f79efb5d10f01e776efd632aaf59db3a5))

- **apply**: Settle a row unavailable when the read did not cover its key
  ([`6517c53`](https://github.com/marcinpsk/nso-adapter/commit/6517c531de0e4860040fdf16fcbed96392118fe5))

- **read**: Keep a coverage contract violation in its own family
  ([#1833](https://github.com/marcinpsk/nso-adapter/pull/1833),
  [`7a5fe7d`](https://github.com/marcinpsk/nso-adapter/commit/7a5fe7d01bdbed969c594b8c833e4fb10994df2d))

- **read**: Report a redistribution component without inventory as unavailable
  ([#1833](https://github.com/marcinpsk/nso-adapter/pull/1833),
  [`01e3065`](https://github.com/marcinpsk/nso-adapter/commit/01e3065da2d10e144c1979858c1c682197d486c7))

- **removal**: Settle a removal in sync only after a clean residue check
  ([`2684a98`](https://github.com/marcinpsk/nso-adapter/commit/2684a98b898ac054012e3f4a90fe3277cdd2e87f))

### Chores

- **deps**: Bump the python-minor-patch group with 6 updates
  ([`9f4cf23`](https://github.com/marcinpsk/nso-adapter/commit/9f4cf236b5b9899d82f991a5ab85ecaf9a97cabc))

### Documentation

- **refresh**: State that nonfailing unavailable reads return True
  ([`baf46b2`](https://github.com/marcinpsk/nso-adapter/commit/baf46b2f36997f0c3af9cd3546ae3ebc6495057e))

### Testing

- **redistribution**: Decode only ok sections in the fake client
  ([`434de1f`](https://github.com/marcinpsk/nso-adapter/commit/434de1fa4539dedbab567dcc2d366f8cf1c19208))

- **removal**: Prove a partial residue check settles the removal unavailable
  ([`49c4ba6`](https://github.com/marcinpsk/nso-adapter/commit/49c4ba660f7edbea57aa7f2c00a549a77dd1b781))


## v1.16.0 (2026-10-23)

### Features

- **refusal**: Add the warn-and-skip conversion catalog ids
  ([`68a5709`](https://github.com/marcinpsk/nso-adapter/commit/68a570982f4bda4cab45c35af57987f3216d94d9))

- **refusal**: Declare the community field on the community-list entry subject
  ([`a8377c3`](https://github.com/marcinpsk/nso-adapter/commit/a8377c3c792b3b304fb0af56e099c015a8dc0781))


## v1.15.1 (2026-10-23)

### Bug Fixes

- **apply**: Count a carried static-route plan only when its stream executes
  ([`4a5570a`](https://github.com/marcinpsk/nso-adapter/commit/4a5570a68ddd2ee21931321e56ebf60ca3d3d0cb))

- **apply**: Count interface attributes only when interface_config executes
  ([`5a80e41`](https://github.com/marcinpsk/nso-adapter/commit/5a80e418d33689f3eeb6e8d2319f81373f10b1ba))

- **apply**: Log a document section that encode_device_document skips
  ([`dacd828`](https://github.com/marcinpsk/nso-adapter/commit/dacd8289eda8e05f44a3e27f49a9c405db7779d5))

- **apply**: Select every apply run with WORKER_APPLY_FORCE
  ([`5a18bc2`](https://github.com/marcinpsk/nso-adapter/commit/5a18bc2c1c33f5c320fb087433efd99486a4d82e))

- **apply**: Select execution rows by carried stream, not by section
  ([`23b574f`](https://github.com/marcinpsk/nso-adapter/commit/23b574f23a1b1c1d5e9b4d2aa13194bd9824b9d5))

- **execution**: Report not-applied outcomes for runs that prepared no attempt
  ([`ef0721d`](https://github.com/marcinpsk/nso-adapter/commit/ef0721d4762267b0982829e344bd30af3f247885))

- **execution**: Skip an unencodable section when deriving unprepared evidence
  ([`46a6995`](https://github.com/marcinpsk/nso-adapter/commit/46a69953c5605508ac363a89d92deffa55c66460))

### Chores

- **deps**: Bump certifi from 2026.5.20 to 2026.10.19
  ([`815f887`](https://github.com/marcinpsk/nso-adapter/commit/815f8872f1a518f6152bfbca3cce733ace61f222))

- **deps**: Bump virtualenv from 21.7.13 to 21.14.9
  ([`e4b37e1`](https://github.com/marcinpsk/nso-adapter/commit/e4b37e17f995e7e20317d2e908ed28bb02acb372))

### Performance Improvements

- **apply**: Hydrate each section once when selecting a frozen apply
  ([`0cb4575`](https://github.com/marcinpsk/nso-adapter/commit/0cb457515fb7818e6d403310361e902cab661f16))

- **execution**: Derive not-applied evidence off the event loop
  ([`06fa26d`](https://github.com/marcinpsk/nso-adapter/commit/06fa26d72b27b281cb48360528d2c7469ab8ea55))


## v1.15.0 (2026-10-21)

### Chores

- **ci**: Bump the actions group with 3 updates
  ([`dfd0e76`](https://github.com/marcinpsk/nso-adapter/commit/dfd0e76488103567289686c7d01ae05591d3b46e))

- **deps**: Bump the python-minor-patch group with 4 updates
  ([`3ec760e`](https://github.com/marcinpsk/nso-adapter/commit/3ec760e0a70f4a070b71249d0835559822013de5))

### Documentation

- **api**: State that carrier fields are authoritative only on terminal generations
  ([`8fe558b`](https://github.com/marcinpsk/nso-adapter/commit/8fe558ba90744bd0a41b76f23d4a6a48eddf569a))

### Testing

- **refusal**: Bound the wait for the first held send
  ([`e6d4f47`](https://github.com/marcinpsk/nso-adapter/commit/e6d4f4789a103b677457c93e8351da6604b979f1))

- **refusal**: Count a budget wait as held only when the send is still pending
  ([`10e047d`](https://github.com/marcinpsk/nso-adapter/commit/10e047d8c33b8bd9b4d6d7527004d55c2ad393e9))

- **refusal**: Drive the budget helper self-tests through the worker
  ([`487957c`](https://github.com/marcinpsk/nso-adapter/commit/487957c062a66ec0916f8d202dd569c85ba96186))

- **refusal**: Fail the budget tests when the held send is not reached
  ([`c2f703f`](https://github.com/marcinpsk/nso-adapter/commit/c2f703f3c8edd7f7f251def8982eebb9352779b9))

- **refusal**: Start the execution budget only after the held send
  ([`bc748cb`](https://github.com/marcinpsk/nso-adapter/commit/bc748cbfafd1b038cc7fe077ba0ff1e44dfb50bc))


## v1.14.0 (2026-10-18)


## v1.13.0 (2026-10-14)

### Bug Fixes

- **store**: Count disposed carriers under their section's result counter
  ([`18e57cb`](https://github.com/marcinpsk/nso-adapter/commit/18e57cbdc48008e2980ebb3a72ec2420fdef2096))

- **store**: Index snapshots and isolate acknowledged history
  ([`067c17c`](https://github.com/marcinpsk/nso-adapter/commit/067c17ca1a38eab2d4fce1b9f6fe64e01108a285))

### Chores

- **deps**: Bump the python-minor-patch group with 8 updates
  ([`665ed6c`](https://github.com/marcinpsk/nso-adapter/commit/665ed6ca40256a0460d142debe9e42c1f6129e5b))


## v1.12.0 (2026-10-09)

### Bug Fixes

- **observation**: Decode IS-IS wire bandwidth integers
  ([`8359315`](https://github.com/marcinpsk/nso-adapter/commit/8359315c7f57c7e64e8f83996b142d0f0ed87db3))

- **observation**: Keep routing credentials presence only
  ([`ca31bf9`](https://github.com/marcinpsk/nso-adapter/commit/ca31bf9e470ea1fb6d08cd967ee9272c58ac3600))

- **observation**: Log each routing entry a projection keeps out of the mirror
  ([`e47fa73`](https://github.com/marcinpsk/nso-adapter/commit/e47fa73d2e23f6d732bb7b93049cd3bca811b958))

### Documentation

- **api**: Observations keep only credential presence flags
  ([`22e9008`](https://github.com/marcinpsk/nso-adapter/commit/22e900880ef0ad34d39c1cb1d6b446fac39a26d5))

### Features

- Add routing and redistribution observations
  ([`8baa2fb`](https://github.com/marcinpsk/nso-adapter/commit/8baa2fb4ca1c5ee39649883dfa7172fd3c5edf5a))

### Testing

- **observation**: Keep the credential status check free of the response body
  ([`3c3478f`](https://github.com/marcinpsk/nso-adapter/commit/3c3478f8c8a5a35a1be46085a58409210c0dc9fd))

- **observation**: Keep the IS-IS mirror when the export has unknown fields
  ([`81bcab2`](https://github.com/marcinpsk/nso-adapter/commit/81bcab2f76e6c55ad41afa37b67076d0a23243fc))


## v1.11.0 (2026-10-09)

### Bug Fixes

- **opengrep**: Require diagnostic handling, not a later reference
  ([`a359515`](https://github.com/marcinpsk/nso-adapter/commit/a35951519ce6957544fd21b173825c762b420ad7))

### Chores

- **deps**: Bump mako from 1.3.12 to 1.4.2
  ([`3b2795a`](https://github.com/marcinpsk/nso-adapter/commit/3b2795ada35e5ebc2676ca8802b4c16b904f16fc))


## v1.10.0 (2026-10-07)


## v1.9.3 (2026-10-06)

### Bug Fixes

- **asn**: Allow BGP source intent without an AS on Junos and TiMOS
  ([`c668413`](https://github.com/marcinpsk/nso-adapter/commit/c668413de2b5e6f2753e96a45496401dae648bea))

- **asn**: Raise TypeError for a non-string NED id
  ([`9063860`](https://github.com/marcinpsk/nso-adapter/commit/90638609aa1b9c5d8f6be7d28a6448d86df4f206))

- **neds**: Classify the TiMOS NED as the timos family
  ([`1bc7514`](https://github.com/marcinpsk/nso-adapter/commit/1bc7514264ad5c1e982be41dd7f13281d784fd11))

### Testing

- **asn**: Check source refusal responses before diagnostics
  ([`9870cc5`](https://github.com/marcinpsk/nso-adapter/commit/9870cc5a55a2dff9a7f69f1301535845c8f2e6d4))


## v1.9.2 (2026-10-05)

### Chores

- **deps**: Bump ruff
  ([`472560b`](https://github.com/marcinpsk/nso-adapter/commit/472560ba121dcb859257eb153ef4dbcf1599c3de))

- **deps**: Bump urllib3 from 2.7.0 to 2.8.0
  ([`0bc0753`](https://github.com/marcinpsk/nso-adapter/commit/0bc07531c5dbe0a4810de5a3fcf4877a545a1aa4))

- **deps**: Bump virtualenv from 21.5.0 to 21.7.13
  ([`480dc61`](https://github.com/marcinpsk/nso-adapter/commit/480dc617d41313aee1643208acb6c28dfae0d450))


## v1.9.1 (2026-10-02)

### Bug Fixes

- Continue partial refresh and validate scope addresses before commit
  ([`34a7390`](https://github.com/marcinpsk/nso-adapter/commit/34a7390de56820aab69d1dae58dd1ca193bdeb6e))

- Preserve structured ASN refusal diagnostics in refresh logs
  ([`76c3092`](https://github.com/marcinpsk/nso-adapter/commit/76c3092f68d30c196e6af4b3437785cda478ff5f))

- **apply**: Revert deploying states only while the run owns the claim
  ([`dcec9da`](https://github.com/marcinpsk/nso-adapter/commit/dcec9dafaec767fce4a113e07224de37746fa653))

- **bgp**: Compare AS numbers as RFC 5396 values, refuse every other spelling
  ([`6480b50`](https://github.com/marcinpsk/nso-adapter/commit/6480b50401867faac7af945ef89a3e6d8c967557))

- **bgp**: Recover from AS refusals without stuck or stale state
  ([`51c245e`](https://github.com/marcinpsk/nso-adapter/commit/51c245ec69f04fdfbef3b0a4cd4356c714f895de))

- **failover**: Block a malformed stored address and let the scope write repair it
  ([`812fc92`](https://github.com/marcinpsk/nso-adapter/commit/812fc9227ff40c3715c8f98c20376a473a65bb41))

- **failover**: Take the active address role from NSO, revert to what NSO had
  ([`7cfead1`](https://github.com/marcinpsk/nso-adapter/commit/7cfead19cdc0ce759811671079987cad0676e888))

- **failover**: Type management addresses as IPs, OOB interval by role
  ([`07c8487`](https://github.com/marcinpsk/nso-adapter/commit/07c848704fb34122e956018606e980d6991a7181))

- **sync**: Keep the failed-surface list when a mirror refresh refuses AS content
  ([`6c146e7`](https://github.com/marcinpsk/nso-adapter/commit/6c146e7668fd105e483cfe689c40c829481a9e72))

### Chores

- **ci**: Bump the actions group with 2 updates
  ([`a6dcbbe`](https://github.com/marcinpsk/nso-adapter/commit/a6dcbbef12ed7b5c312a2cc8997b4a058e8baae8))

- **deps**: Bump watchfiles in the python-minor-patch group
  ([`ed01aae`](https://github.com/marcinpsk/nso-adapter/commit/ed01aae296cd98179239c8f20a72a67a3871fd86))

- **license**: Adopt REUSE and check every file with reuse lint
  ([`49a31f9`](https://github.com/marcinpsk/nso-adapter/commit/49a31f9c4b48c2865eefa1bd438e21807372adc4))

- **license**: Require the SPDX header on empty Python files too
  ([`2ebb7c8`](https://github.com/marcinpsk/nso-adapter/commit/2ebb7c8340354ec8daa37c02dcadc2a04f9bf670))

- **license**: Require the SPDX header on every Python file
  ([`b4be319`](https://github.com/marcinpsk/nso-adapter/commit/b4be3199eb2ebfbe09ce4bdd146b67bcb5d302cf))

### Documentation

- **api**: List 409 on the AS-bearing intent PUT headings
  ([`3f7109f`](https://github.com/marcinpsk/nso-adapter/commit/3f7109fdf84733f0d51db4da61efc570fb09042b))

### Refactoring

- **bgp**: Remove unused mirror validation and simplify refusal setup
  ([`a1ef132`](https://github.com/marcinpsk/nso-adapter/commit/a1ef132f82a0cf1e8de1b8ad7f9b96e424e1536b))

### Testing

- Distinguish narrow refusal handlers in the claim loss guard
  ([`3a8978d`](https://github.com/marcinpsk/nso-adapter/commit/3a8978d0ad57ef8ab1cde94d258087713d799f01))


## v1.9.0 (2026-09-29)

### Bug Fixes

- Honor provision attempt during active pair lookup
  ([`c8d607c`](https://github.com/marcinpsk/nso-adapter/commit/c8d607c83c844067d5d3b26437578e0ddc295109))

- **store**: Create async store engines only through a driver-checked factory
  ([`102d8c2`](https://github.com/marcinpsk/nso-adapter/commit/102d8c287c7a4452ef2173e089472f356fdcf4fd))

- **store**: Refuse a non-PostgreSQL URL with StoreEngineUrlError
  ([`e103e1a`](https://github.com/marcinpsk/nso-adapter/commit/e103e1a1ddd54a08f96fdc6c0869846ede64a489))

- **subinterface**: Require an explicit dot1q tag end to end
  ([`c37871e`](https://github.com/marcinpsk/nso-adapter/commit/c37871e0197188e4ab815e9983c0406920b516a6))

- **subinterface, svi**: Parse VLAN ids as strict integers
  ([`9f30405`](https://github.com/marcinpsk/nso-adapter/commit/9f30405769193d580a5e40b9354943c776be5e5d))

- **svi**: Refuse an SVI read or intent without a valid VLAN id
  ([`9a6436d`](https://github.com/marcinpsk/nso-adapter/commit/9a6436dc73a114a5fc0cdbc1dd258d5b2b1bbd09))

- **vlan**: Refuse VLAN ids outside 802.1Q 1..4094 at every boundary
  ([`bdb42c2`](https://github.com/marcinpsk/nso-adapter/commit/bdb42c2c24c84394778af272eef32e5c64c7703e))

### Chores

- **opengrep**: Require the VlanId alias on API VLAN fields
  ([`e49909e`](https://github.com/marcinpsk/nso-adapter/commit/e49909e3997b4d9520534f7ed177cfba0e20aded))

### Features

- **cutover**: Add discard-read-jobs and reset runner commands
  ([`d499f4f`](https://github.com/marcinpsk/nso-adapter/commit/d499f4f1450529d8bbe007b5efa7e930941506a6))

- **provision**: Serve provision attempts to the plugin
  ([`2e80775`](https://github.com/marcinpsk/nso-adapter/commit/2e80775976e282b1840f69d19bbed0db5b8135ee))

### Testing

- **cutover**: Use the shared retired-URL fixture for the non-PostgreSQL case
  ([`532be2e`](https://github.com/marcinpsk/nso-adapter/commit/532be2e49781dbb600df7d05a68fc5a3ebd802ef))


## v1.8.0 (2026-09-28)

### Bug Fixes

- **api**: Mark the preview unavailable when the recheck finds a tampered generation
  ([`59d2ba3`](https://github.com/marcinpsk/nso-adapter/commit/59d2ba352eb73b533cee8d7656fb43fefe76ce77))

- **guards**: Detect authority unpacking in every binding target
  ([`300aaed`](https://github.com/marcinpsk/nso-adapter/commit/300aaede8ec0faaf393c65a7d170945ce6ccca3c))

- **guards**: Reject a rebound module receiver in the cutover NULL reset
  ([`4b576a2`](https://github.com/marcinpsk/nso-adapter/commit/4b576a2cfc0058c2e22f14973d8afef5f75a4c54))

- **lint**: Ban relative imports so the generation guard sees every construction
  ([`013baca`](https://github.com/marcinpsk/nso-adapter/commit/013baca54bb4c1fbb21287e8d222423fff4a9fba))

- **worker**: Start only the head's job in an inspected release
  ([`ff55031`](https://github.com/marcinpsk/nso-adapter/commit/ff55031988d45a8490189c86c3552f767f25a3db))

### Chores

- **ci**: Bump the actions group with 2 updates
  ([`8dad61c`](https://github.com/marcinpsk/nso-adapter/commit/8dad61c0bb9e23b4b1b051b2a84c66deea1d635f))

- **deps**: Bump ruff in the python-minor-patch group
  ([`3596660`](https://github.com/marcinpsk/nso-adapter/commit/35966602e611da5cc61f0e435e433c1ccc807072))

### Refactoring

- **guards**: Share authority write patterns across scopes
  ([`3614984`](https://github.com/marcinpsk/nso-adapter/commit/36149840cbc47edffd1c199d0f172c72f9cb244a))


## v1.7.0 (2026-09-25)

### Features

- **evidence**: Report each generation's stream revisions in deployment evidence
  ([`6227725`](https://github.com/marcinpsk/nso-adapter/commit/622772536f1c2cfa5ec27fc3fe2bc422d12d25ca))

- **switching**: Order preparations by source revision and report unauthorized deletions
  ([`3de085f`](https://github.com/marcinpsk/nso-adapter/commit/3de085fe843ca12d02cb93f8aff8e9afd6c2e21a))

### Refactoring

- **switching**: Derive the snapshot digest from the validated snapshots
  ([`270827f`](https://github.com/marcinpsk/nso-adapter/commit/270827f9f51df452f4bff7954da379004558a47d))


## v1.6.0 (2026-09-24)

### Bug Fixes

- Update tests/test_secret_discipline.py
  ([`b961b49`](https://github.com/marcinpsk/nso-adapter/commit/b961b4903aad0d20a30d81ecff794ba56cf817b1))

- **diagnostics**: Close remaining disclosure and guard gaps
  ([`652714f`](https://github.com/marcinpsk/nso-adapter/commit/652714ffe28c81c332ce316c66aebf8ac31a5d4e))

- **diagnostics**: Close review disclosure and guard gaps
  ([`145745c`](https://github.com/marcinpsk/nso-adapter/commit/145745c49a8716acc15da6661b6275c444d4bb78))

- **jobs**: Log job failures as their classification, not the exception text
  ([`e6d70d4`](https://github.com/marcinpsk/nso-adapter/commit/e6d70d4807922f73e5555d44a484c795420e55e2))

### Testing

- Guard secret assertions on serialized surfaces
  ([`010933c`](https://github.com/marcinpsk/nso-adapter/commit/010933c129fc3bc28d16aa00c968293e0e180375))

- **diagnostics**: Isolate the process-global device reference key per test
  ([`9f4a2be`](https://github.com/marcinpsk/nso-adapter/commit/9f4a2bed67db9f75343d0b88fb02f903f3213fdf))

- **lint**: Accept repeated unaliased imports of one package
  ([`9bac0d4`](https://github.com/marcinpsk/nso-adapter/commit/9bac0d454c6459dbfd42e79873f350f60514273a))

- **secrets**: Guard interface and device-id key checks
  ([`cc99ef3`](https://github.com/marcinpsk/nso-adapter/commit/cc99ef3790b2657c60313f3b61719447442e6ad9))

- **secrets**: Inspect pass-through comprehension iterables
  ([`ad7a76b`](https://github.com/marcinpsk/nso-adapter/commit/ad7a76b673ed374fbe9b4fd7367d749cc0c4f160))


## v1.5.0 (2026-09-22)

### Bug Fixes

- **guards**: Carry aliases across child definitions
  ([`7bb4150`](https://github.com/marcinpsk/nso-adapter/commit/7bb4150fd1f35686c8f8be65b242d7c892eb0d8d))

- **guards**: Close scanner and raised-message review gaps
  ([`b77ddbf`](https://github.com/marcinpsk/nso-adapter/commit/b77ddbf0944d9835e750e40d1b8c6bb044c413cb))

- **guards**: Preserve deferred and terminal alias states
  ([`77c5b02`](https://github.com/marcinpsk/nso-adapter/commit/77c5b024c7bba0008284e850397f50b3b1558340))

- **guards**: Prove nested calls safe on simple paths
  ([`fa72a65`](https://github.com/marcinpsk/nso-adapter/commit/fa72a650cf39b7b7581a21416868afe8c173951b))

- **guards**: Retain later aliases for deferred children
  ([`a963c93`](https://github.com/marcinpsk/nso-adapter/commit/a963c935215b04b9c779127fa0b711423c58e380))

- **guards**: Track outcome aliases across context exits
  ([`47541b7`](https://github.com/marcinpsk/nso-adapter/commit/47541b7c188842cea0cd0fe7b69e0d0b448dbc90))

- **review**: Keep valid LAG rows and resolve disclosure aliases by path
  ([`1e79fe9`](https://github.com/marcinpsk/nso-adapter/commit/1e79fe9aaf58791d0a6d4fc570fe93cb09ad6f28))


## v1.4.2 (2026-09-21)

### Bug Fixes

- Address remaining review findings
  ([`cdfb7d7`](https://github.com/marcinpsk/nso-adapter/commit/cdfb7d76b78ea1c4ce37e811196bf556d8d7d884))

- Address review findings
  ([`45eef5c`](https://github.com/marcinpsk/nso-adapter/commit/45eef5c5631fd83f7c158d0a94bcfa0d87819bf3))

- Track try-body aliases and guard secret assertions
  ([`a077451`](https://github.com/marcinpsk/nso-adapter/commit/a077451d9750f2e978da8db877a287ffae41a867))

- Update vlan.py
  ([`973cfeb`](https://github.com/marcinpsk/nso-adapter/commit/973cfeb64e8563d895ac56f9927ce6362a16ab6f))

- **api**: Redact the caller's own selection key from the 422 location
  ([`116781d`](https://github.com/marcinpsk/nso-adapter/commit/116781d9701a94b938bb9946fe5bf5edddafc154))

- **diagnostics**: Classify the exception text the apply logs render
  ([`79a89a8`](https://github.com/marcinpsk/nso-adapter/commit/79a89a89331995611938b5385be474d64826acf8))

- **diagnostics**: Close the section-code class and three caller-text leaks
  ([`61c9e84`](https://github.com/marcinpsk/nso-adapter/commit/61c9e84ade3338f7fb2532d5ae2c11259e227c32))

- **diagnostics**: Keep NED identifiers and device names out of capability records
  ([`3ab4c1e`](https://github.com/marcinpsk/nso-adapter/commit/3ab4c1e6b479b98ab2c77bd4033bcb1d4e12ec0d))

- **diagnostics**: Name the apply device by its adapter id where one is in scope
  ([`7ee9230`](https://github.com/marcinpsk/nso-adapter/commit/7ee92305206d9eebc643a1fe371aca27afe7f97c))

- **diagnostics**: Omit stream URLs and device names
  ([`51a23f8`](https://github.com/marcinpsk/nso-adapter/commit/51a23f8e5037cff3677c2bb9be8b7dd62228ded1))

- **diagnostics**: Remove remaining raw identifiers
  ([`ecb0584`](https://github.com/marcinpsk/nso-adapter/commit/ecb05847aed139a3b3557019b171fd566ecd7b3b))

- **guards**: Correct the try-flow states and widen the URL rule scope
  ([`d4f93be`](https://github.com/marcinpsk/nso-adapter/commit/d4f93be790424c6242148b14230c808a8e0485bf))

- **importer,onboarding**: Close three read and rekey race defects
  ([`aeaaf14`](https://github.com/marcinpsk/nso-adapter/commit/aeaaf146465bf0bc9297654aba9df48f88149e45))

- **onboarding**: Classify integrity failures before treating them as races
  ([`8c4fa72`](https://github.com/marcinpsk/nso-adapter/commit/8c4fa72bcedce60222366f9c5b19e62203e3ea70))

- **onboarding**: Keep the classified failure in the provisioning record
  ([`1ecd8ff`](https://github.com/marcinpsk/nso-adapter/commit/1ecd8ff454439e7af2a7f0278d84bf089a2545c3))

- **onboarding**: Log step classifications, not the step payload
  ([`aea1ad8`](https://github.com/marcinpsk/nso-adapter/commit/aea1ad807b4104ad56fc6975aad9b6fcbf1f058c))

- **onboarding**: Name the provisioned device by adapter id, not by NSO name
  ([`e28225f`](https://github.com/marcinpsk/nso-adapter/commit/e28225f736aaa2767517b7797e47cfa583f4337f))

- **opengrep**: Stop banning the operator-authored NSO instance name
  ([`05df0d7`](https://github.com/marcinpsk/nso-adapter/commit/05df0d758df55eab5913651f96362954416d646e))

- **read-outcome**: Keep the caller's device name out of the generated repr
  ([`690c2e7`](https://github.com/marcinpsk/nso-adapter/commit/690c2e73d5399b73b35f6ad96c825e5fb8ca7dcb))

- **read-outcome**: Refuse a read classification no reader can produce
  ([`b808958`](https://github.com/marcinpsk/nso-adapter/commit/b808958c8a551fc9de4ace1b7b2be5eb3961303b))

- **read-outcome**: Validate where every failure code can come from
  ([`8e57b16`](https://github.com/marcinpsk/nso-adapter/commit/8e57b16ed5a5ee8e8245a8e08c22a477a3b9932b))

- **review**: Address latest adapter findings
  ([`5ded00d`](https://github.com/marcinpsk/nso-adapter/commit/5ded00de04899f82a362d578bb74d0cdd3e0f48c))

- **review**: Centralize Vault value selection
  ([`045789e`](https://github.com/marcinpsk/nso-adapter/commit/045789e702347ba9e017647f285aa966ee938065))

- **review**: Close adapter guard gaps
  ([`99df323`](https://github.com/marcinpsk/nso-adapter/commit/99df323977715091b7e462003af6d664112ba828))

- **review**: Close adapter validation gaps
  ([`d3d8dd9`](https://github.com/marcinpsk/nso-adapter/commit/d3d8dd96937093ac595761f189bf19ba03b59b8e))

- **review**: Close diagnostic guard gaps
  ([`9c62196`](https://github.com/marcinpsk/nso-adapter/commit/9c62196f6c0854c3f70c8b63ee4fe9eb109230fb))

- **review**: Close remaining adapter findings
  ([`76d9f6b`](https://github.com/marcinpsk/nso-adapter/commit/76d9f6b6af791064b5818868d75f9bb885e3f075))

- **review**: Close remaining safety gaps
  ([`cae1bc5`](https://github.com/marcinpsk/nso-adapter/commit/cae1bc58003dd3b8e61ba9cec910fe11e5281f53))

- **review**: Close structured logging guard gaps
  ([`a24f2ce`](https://github.com/marcinpsk/nso-adapter/commit/a24f2ce5a83f4e50ac17c9e24ac11a084270085a))

- **review**: Cover raw exception renderers
  ([`c89bc1f`](https://github.com/marcinpsk/nso-adapter/commit/c89bc1fe397e64050d838a59561dd24c79795fd2))

- **review**: Harden input boundary contracts
  ([`a978cba`](https://github.com/marcinpsk/nso-adapter/commit/a978cba61e4085b198b9a83515dc442f4a7b612b))

- **review**: Narrow Vault value validation
  ([`6691a95`](https://github.com/marcinpsk/nso-adapter/commit/6691a950e4bd7a94aad97013ebefb5156b2e8336))

- **review**: Remove credential baseline bypass
  ([`1dfc18e`](https://github.com/marcinpsk/nso-adapter/commit/1dfc18e78aeb67572801cac20e0748c5e625e548))

- **secret-discipline**: Credit only unconditional non-disclosure clears
  ([`eb9bec0`](https://github.com/marcinpsk/nso-adapter/commit/eb9bec0709240f9fa134793c9593fad6b91a81ff))

- **secret-discipline**: Read a surface off an inspected method call
  ([`3c80ef9`](https://github.com/marcinpsk/nso-adapter/commit/3c80ef98abaf756ebb36eab58f428c9814d22c44))

- **secrets**: Mint the operation id before any handler-owned failure
  ([`0b62e47`](https://github.com/marcinpsk/nso-adapter/commit/0b62e474e4076ea457576fbbfa8ccd4eed950827))

- **secrets**: Refuse a Vault payload that is not a mapping
  ([`80d7a96`](https://github.com/marcinpsk/nso-adapter/commit/80d7a96513f3484ef4541be983ed651199640c18))

- **vlan**: Refuse a boolean where a wire integer is expected
  ([`e9a47b5`](https://github.com/marcinpsk/nso-adapter/commit/e9a47b579c00a64368afa73dc7ce2ba2ce0a5e53))

- **vlan**: Reject malformed tagged-VLAN chunks instead of dropping them
  ([`64f8548`](https://github.com/marcinpsk/nso-adapter/commit/64f85485eb65311a6067ca8a8ea788b57b3922d0))

### Chores

- **ci**: Bump astral-sh/setup-uv in the actions group
  ([`01e695b`](https://github.com/marcinpsk/nso-adapter/commit/01e695bd2db92c5f5ea60da1c89d7389ab87e776))

- **deps**: Bump anyio from 4.13.0 to 4.14.2
  ([`420f61b`](https://github.com/marcinpsk/nso-adapter/commit/420f61ba2c1e2f7726f5d15803d1039303f77e33))

- **deps**: Bump the python-minor-patch group with 4 updates
  ([`3f91ae9`](https://github.com/marcinpsk/nso-adapter/commit/3f91ae96193e30bf90bd38ea614e6e73d785995c))

- **docs**: Keep internal notes local
  ([`26e7dcf`](https://github.com/marcinpsk/nso-adapter/commit/26e7dcf9c5dc98c3ddc0c33f26ab90e814d11e3d))

- **opengrep**: Cover raw string expressions
  ([`af95b9c`](https://github.com/marcinpsk/nso-adapter/commit/af95b9c43f44b1a6b99c70c31025b04831aa7e43))

- **opengrep**: Gate the store API shapes
  ([`efe7754`](https://github.com/marcinpsk/nso-adapter/commit/efe7754a11ba2e3b92909fc4a45391ebc2440b0a))

- **opengrep**: Track aliased identifiers into diagnostic sinks
  ([`f67e2ff`](https://github.com/marcinpsk/nso-adapter/commit/f67e2ff09ece178b72458ba39a5a245fb352fd42))

### Documentation

- **api-contract**: Name the harvest response key secret_hash
  ([`e1cc6a1`](https://github.com/marcinpsk/nso-adapter/commit/e1cc6a15e647caf8e846c9f83c45892dba75709f))

- **review**: Use semantic test references
  ([`fe81dad`](https://github.com/marcinpsk/nso-adapter/commit/fe81dad04a702a9cd6a3224b6f6a3d93f5fea1cb))

- **store**: State the fingerprint contract on SnmpCommunity
  ([`63a4732`](https://github.com/marcinpsk/nso-adapter/commit/63a47323fa7bd3c0b0e174a4eb92edb555e834ca))

### Testing

- Detect bare attribute decorators in exception-context guard and redact stream URL assertion
  failures
  ([`ab76f71`](https://github.com/marcinpsk/nso-adapter/commit/ab76f7189e50d7c51d0ec39e7d6fd8a7e7d1c77f))

- Preserve exception aliases across branches
  ([`5cb2d8e`](https://github.com/marcinpsk/nso-adapter/commit/5cb2d8e497243ad0f4f3b917995aae520f1143b9))

- **apply-promotion**: Clear the record before the assertions that print it
  ([`55452ca`](https://github.com/marcinpsk/nso-adapter/commit/55452cad48b8c13791517c61d5bf88cf515821f4))

- **device-state**: Pin the clean chain on an undecodable device-state body
  ([`407d741`](https://github.com/marcinpsk/nso-adapter/commit/407d741527684adbcb90b87ba8b02799d0bc8848))

- **guards**: Assert the conflict rule ignores a typed refusal
  ([`51e003b`](https://github.com/marcinpsk/nso-adapter/commit/51e003b2055ed8f1f62ce75d228f74a38dafaf2f))

- **guards**: Close three holes the AST scanners walked past
  ([`fb97af8`](https://github.com/marcinpsk/nso-adapter/commit/fb97af88f564b70b960b114642aef4bdc5208f30))

- **guards**: Pin the identifier policy as a set, not a text search
  ([`1f21e55`](https://github.com/marcinpsk/nso-adapter/commit/1f21e5549be1d21a4d1cfd411c0b924639aa0311))

- **importer-sinks**: Bind structured assignment targets in the exception-alias scan
  ([`c1777cb`](https://github.com/marcinpsk/nso-adapter/commit/c1777cba6c84fa89c8199915eb20279fc8b36bbe))

- **lint**: Isolate the OpenGrep prerequisite from the host's PATH
  ([`20380b8`](https://github.com/marcinpsk/nso-adapter/commit/20380b83aca55be98d05dd0b8d6e3a44a4e0328b))

- **lint**: Resolve bash through the restricted PATH
  ([`e8b7d8a`](https://github.com/marcinpsk/nso-adapter/commit/e8b7d8a3b94ce6cd76da34d2bc820079f571f0df))

- **readsem**: Pin the two contracts a review round asked us to break
  ([`a4b2376`](https://github.com/marcinpsk/nso-adapter/commit/a4b2376ecf24a2b73fa708884c1e19dba8379c37))

- **secret-discipline**: Cover test_main_lifespan in the non-disclosure registry
  ([`d979024`](https://github.com/marcinpsk/nso-adapter/commit/d9790246f0e618f02c0d40a0cfb3edcf0dc78b71))

- **secret-discipline**: Route envelope and refresh checks through the helpers
  ([`41eb14b`](https://github.com/marcinpsk/nso-adapter/commit/41eb14b961438d6662d05c83eb352f76d51c6f6d))

- **secret-discipline**: Route the API non-disclosure assertions through the helpers
  ([`d07732c`](https://github.com/marcinpsk/nso-adapter/commit/d07732ca48e4497518098a917c40eac745e9143e))

- **secrets**: Capture the fingerprint rejection before matching its diagnostic
  ([`97f4272`](https://github.com/marcinpsk/nso-adapter/commit/97f427220d55c88a67739c8e64616d812c8d1b72))

- **secrets**: Clear the protected value before the assertion that prints it
  ([`f7760b4`](https://github.com/marcinpsk/nso-adapter/commit/f7760b41ec79c367773266765854db8c5a92e425))

- **secrets**: Clear the protected value before the diagnostics that render it
  ([`a92ecf2`](https://github.com/marcinpsk/nso-adapter/commit/a92ecf29968ca0c303f922ed6a30baa0b1457433))

- **secrets**: Judge a body that holds protected material, helper call or not
  ([`0964b87`](https://github.com/marcinpsk/nso-adapter/commit/0964b87731a5999bb14f199420b30fd060796355))

- **secrets**: Keep request URLs and protected text out of assertion output
  ([`cf2b151`](https://github.com/marcinpsk/nso-adapter/commit/cf2b151fff4432c3173f435d681d78a3f7a9319a))

- **secrets**: Name the absence check that must not print its surface
  ([`ec68b8a`](https://github.com/marcinpsk/nso-adapter/commit/ec68b8a783515b1920f46131238d278b33d1d14d))

- **secrets**: Run every non-disclosure check before pytest can render it
  ([`6895de0`](https://github.com/marcinpsk/nso-adapter/commit/6895de01a648b83345ef15ae1f08fba57457f2d7))

- **snmp**: Align FakeVault with the production field type
  ([`623a02d`](https://github.com/marcinpsk/nso-adapter/commit/623a02d4f10c38bdd9f575f3194cc4ea39451dd8))


## v1.4.1 (2026-09-14)

### Bug Fixes

- **ci**: Derive zizmor consumers from uv lock
  ([`60e2093`](https://github.com/marcinpsk/nso-adapter/commit/60e2093e3c7c588711e1adf3f31c640195493f86))

### Chores

- **deps**: Bump the python-minor-patch group with 3 updates
  ([`b2969e2`](https://github.com/marcinpsk/nso-adapter/commit/b2969e2f870a9d0ec36b54419b5e7fa345b8c8f6))

- **deps**: Bump types-pyyaml from 6.0.12.20260815 to 6.0.12.20260906
  ([`4c2ae37`](https://github.com/marcinpsk/nso-adapter/commit/4c2ae37b525373b168c092f6b9e16421978c3546))

### Documentation

- Keep internal design notes local
  ([`49b7963`](https://github.com/marcinpsk/nso-adapter/commit/49b79638160cd78f26f1cb47b41136d2f6c38997))


## v1.4.0 (2026-09-13)

### Bug Fixes

- **actions**: Reject retired force-removal fields
  ([`3953392`](https://github.com/marcinpsk/nso-adapter/commit/39533926bc3f46181491871b6823a682a320b7a2))

- **apply**: Classify typed preview failures
  ([`ce4aa45`](https://github.com/marcinpsk/nso-adapter/commit/ce4aa45e45e9aca726f325201f0f15e75ffe3241))

- **apply**: Enforce certified reads and removal authority
  ([`29b60a2`](https://github.com/marcinpsk/nso-adapter/commit/29b60a2b459740d4ed0fd84f69c16633bc12c136))

- **apply**: Redact unexpected failure details
  ([`415f566`](https://github.com/marcinpsk/nso-adapter/commit/415f566ee4f1e6451c4ccee390509eb4673823ee))

- **apply**: Sanitize typed failure summaries
  ([`c35a3d1`](https://github.com/marcinpsk/nso-adapter/commit/c35a3d197b0dc60e98c346be920e0d5f705044b3))

- **ospf**: Enable synthesized processes
  ([`2cabc36`](https://github.com/marcinpsk/nso-adapter/commit/2cabc36b41727d483d9aa90e18c1229bd45851e5))

- **projection**: Annotate the registry helper with the type it returns
  ([`62c9a83`](https://github.com/marcinpsk/nso-adapter/commit/62c9a83954fe5d0a9d567583011a830ea424c74d))

- **projection**: Take both section facts from the registry
  ([`ae092f4`](https://github.com/marcinpsk/nso-adapter/commit/ae092f409c72c06306ad42059b9fcf5b7d98ae59))

- **removal**: Refuse an authority scope that names no section
  ([`ba61baf`](https://github.com/marcinpsk/nso-adapter/commit/ba61baf5ac4dc8bab5f5bc53724fe1ad0bb60fec))

- **review**: Harden removal authority and sweep rollback
  ([`9921ccf`](https://github.com/marcinpsk/nso-adapter/commit/9921ccf626a3db29678f5c2e7752648374fd5d65))

- **review**: Tighten aggregate test contracts
  ([`89858d5`](https://github.com/marcinpsk/nso-adapter/commit/89858d54aca3f62321bfd5423797aeb8d9569310))

### Documentation

- **api**: Describe aggregate apply preview
  ([`76fc1b7`](https://github.com/marcinpsk/nso-adapter/commit/76fc1b7229f2d5b14b6b93b6a1062fc9fadaf703))

### Refactoring

- **actions**: Drop the force-removal interfaces field that narrows nothing
  ([`6627d42`](https://github.com/marcinpsk/nso-adapter/commit/6627d4215bdc0da0c3122f80156b3c8021c659f4))

- **receipt**: Build the authorized table mapping once
  ([`26456b7`](https://github.com/marcinpsk/nso-adapter/commit/26456b764dd35623d4cd30dbb7edd142b6c04ea9))

- **static-route**: Spell the execution key with its constant
  ([`be80ec6`](https://github.com/marcinpsk/nso-adapter/commit/be80ec6e250d94f2bd88bb12e3809ae7e17c14d1))

### Testing

- Validate aggregate document device identity
  ([`dba6b8c`](https://github.com/marcinpsk/nso-adapter/commit/dba6b8ceb2b923278bbbea63886adb6d4e5b6080))

- **apply**: Select the revision the prepare returned
  ([`872d815`](https://github.com/marcinpsk/nso-adapter/commit/872d815d2370399e9e466bbcc86569eaae84494f))

- **apply**: Strengthen aggregate behavior checks
  ([`5cd49be`](https://github.com/marcinpsk/nso-adapter/commit/5cd49be38e720f4898db970330c29f59bb677dd3))

- **cutover**: Assert the clean bill the removal actually records
  ([`bba7925`](https://github.com/marcinpsk/nso-adapter/commit/bba79250162b6534aec50ad01d5fedb6e5e0ac8d))

- **secrets**: Report the index, not the secret, when a record repeats one
  ([`828f109`](https://github.com/marcinpsk/nso-adapter/commit/828f109b613743500dfaa859bdafb03459aac2a7))

- **snmp**: Assert the removal job reaches a terminal success
  ([`c91543a`](https://github.com/marcinpsk/nso-adapter/commit/c91543af8e0b31a07857ac2b188b2dfc34250616))


## v1.3.0 (2026-09-09)

### Chores

- **ci**: Bump python-semantic-release/python-semantic-release
  ([`d9eb462`](https://github.com/marcinpsk/nso-adapter/commit/d9eb4626a7390fdcaa18569fd07a5343805bc83a))

- **deps**: Bump ruff in the python-minor-patch group
  ([`204ac4f`](https://github.com/marcinpsk/nso-adapter/commit/204ac4f8f1f6564f3a820b717d1754c6f92b24c3))

### Testing

- **api**: Prove a non-MAC LACP system-id replays through apply
  ([`43c2c96`](https://github.com/marcinpsk/nso-adapter/commit/43c2c96dd8a5d55cd9dba30ab974d45e296a10da))


## v1.2.1 (2026-09-01)

### Bug Fixes

- **failover**: Clear stale conflict after failback
  ([`46572a4`](https://github.com/marcinpsk/nso-adapter/commit/46572a4281f12ceed4e13d96b28de54b61a95ea6))

- **failover**: Log adapter device identity
  ([`85a3fc5`](https://github.com/marcinpsk/nso-adapter/commit/85a3fc5de9885dc1fd0da27d5dddcb24e0a694bb))

- **failover**: Preserve durable conflict reasons
  ([`826383d`](https://github.com/marcinpsk/nso-adapter/commit/826383db18a1746307ffe75b1e5b48bc82102a1c))

- **failover**: Retain the active OOB address
  ([`fdf287f`](https://github.com/marcinpsk/nso-adapter/commit/fdf287fde5514f3a9d2d894ee7d198b56e0b811c))

- **removal**: Enforce stream scope ownership
  ([`22ba3da`](https://github.com/marcinpsk/nso-adapter/commit/22ba3dabfd79f193aa8a5e88482b64c89a5b485b))

- **removal**: Require explicit projection streams
  ([`fa3e18a`](https://github.com/marcinpsk/nso-adapter/commit/fa3e18a4644b85233f078db71d3fd17c97c6fd20))

- **scripts**: Avoid logging secret-shaped data
  ([`4204fda`](https://github.com/marcinpsk/nso-adapter/commit/4204fdab7d0a05ec0fa6561eaebe63f6521934b7))

- **scripts**: Use neutral timing bucket name
  ([`dab69be`](https://github.com/marcinpsk/nso-adapter/commit/dab69beb8b56738b270f949b9b530a55db71deb8))

- **static-route**: Settle renderer-equivalent applies
  ([`9afcfdc`](https://github.com/marcinpsk/nso-adapter/commit/9afcfdc88e4454aaed9065190405ed8cb955ba1b))

### Documentation

- **failover**: Clarify active OOB conflict roles
  ([`f3ae051`](https://github.com/marcinpsk/nso-adapter/commit/f3ae0510d2d3e81a247e726d3a9292bd49f7acba))

- **static-route**: Use semantic fingerprint wording
  ([`740df30`](https://github.com/marcinpsk/nso-adapter/commit/740df30daef387f7b6f2c8d0be59eb88e5b3edbc))

### Testing

- Strengthen removal and failover regressions
  ([`d093bff`](https://github.com/marcinpsk/nso-adapter/commit/d093bffa8bcec59e8ff3fa9a47f274c8c3668298))


## v1.2.0 (2026-08-30)

### Bug Fixes

- Address adapter review findings
  ([`c3b579b`](https://github.com/marcinpsk/nso-adapter/commit/c3b579b7986e6bb3c08100a5d7e1a99506cbe0ca))

- Cover queue review findings
  ([`774a642`](https://github.com/marcinpsk/nso-adapter/commit/774a642f96d69ee2aefe50c1bd6fb8d4d0ddd330))

- **api**: Bound raw deployment-evidence id traversal
  ([`11fc7b8`](https://github.com/marcinpsk/nso-adapter/commit/11fc7b869921ff5f4b7867c7cef8ef628b7f9e00))

- **api**: Document both apply conflicts
  ([`4306040`](https://github.com/marcinpsk/nso-adapter/commit/4306040c0e1481b5d6a3e2ed5b8ca38427fdd13a))

- **api**: Split the deployment-evidence raw and distinct bounds
  ([`39be9a6`](https://github.com/marcinpsk/nso-adapter/commit/39be9a6448bfa1cec250eed00a40aa6a861232ed))

- **apply**: Refuse carriers without generations
  ([`2d259cf`](https://github.com/marcinpsk/nso-adapter/commit/2d259cf191f9fd2a368a98c9fed6110ce4f127de))

- **core**: Take the device row before the projection counter everywhere
  ([`65e9411`](https://github.com/marcinpsk/nso-adapter/commit/65e9411f2cbebf637ca193f50e578f119892dbd4))

- **evidence**: Deduplicate attempt IDs in linear time
  ([`7064555`](https://github.com/marcinpsk/nso-adapter/commit/7064555c7e6b6df1079df38590950f5d8dc74bfb))

- **evidence**: Resolve the PR #33 review wave
  ([`b3f52e1`](https://github.com/marcinpsk/nso-adapter/commit/b3f52e19d14f58df1d294613d957582681c017c6))

- **generation**: Isolate corrupt recovery heads
  ([`dbef048`](https://github.com/marcinpsk/nso-adapter/commit/dbef0489cdc975b9e8f2e47608c10e8a86578ca6))

- **generation**: Isolate recovery database failures
  ([`afee5e4`](https://github.com/marcinpsk/nso-adapter/commit/afee5e49e2797ed2631e59d048ce016e3bda2e39))

- **generation**: Isolate recovery-domain failures
  ([`e1c0372`](https://github.com/marcinpsk/nso-adapter/commit/e1c0372c38d564019557c33547b456d9ae7e4256))

- **generation**: Lock the carrier before trusting its status
  ([`b08cc30`](https://github.com/marcinpsk/nso-adapter/commit/b08cc30a4b98f16c7a77db8dab7d8ab095697b02))

- **generation**: Take the projection device lock as NO KEY UPDATE
  ([`221c2db`](https://github.com/marcinpsk/nso-adapter/commit/221c2dbae6c03f429747a5916df2caebe5f823e6))

- **generation**: Yield instead of blocking on a carrier a worker holds
  ([`92be73e`](https://github.com/marcinpsk/nso-adapter/commit/92be73e63b5cf4938ad07e0a885b7523404d114e))

- **onboarding**: Route offboard orphan terminalization through the claim module
  ([`7d1d294`](https://github.com/marcinpsk/nso-adapter/commit/7d1d294720c612f08ba18ebc0199e71516e1343a))

- **queue**: Reject invalid removal carriers
  ([`b2e0bbd`](https://github.com/marcinpsk/nso-adapter/commit/b2e0bbde3088c2cdce42743f2e577b9bc1cc6822))

- **review**: Resolve recovery review gate
  ([`1f97569`](https://github.com/marcinpsk/nso-adapter/commit/1f97569c602fe85c219a6f8765b92fe8038d87c4))

- **store**: The queue-class downgrade validates before recreating the old index
  ([`482c894`](https://github.com/marcinpsk/nso-adapter/commit/482c89441f9bc09599ac4e3e649ba1bf89381c9f))

- **test**: Handle schemas without job trigger
  ([`343b7fd`](https://github.com/marcinpsk/nso-adapter/commit/343b7fddcb71b60f64ea26c479dd1931fb79c9a2))

- **types**: Route the offboard bulk terminalize through execute_dml
  ([`978fc06`](https://github.com/marcinpsk/nso-adapter/commit/978fc06644efc831cda45f7a12bf7d79816bac01))

- **types**: Satisfy the mypy gate after rebasing onto develop
  ([`cc8314d`](https://github.com/marcinpsk/nso-adapter/commit/cc8314d7a772f0bca5613684583aef1ed129413e))

### Documentation

- **api**: State the heterogeneous admission rules the adapter really has
  ([`cf663df`](https://github.com/marcinpsk/nso-adapter/commit/cf663df4fe3fbcad7e32e13e8f308c7faa455afe))

- **api**: State which generations carry the apply attempt id
  ([`8f342f1`](https://github.com/marcinpsk/nso-adapter/commit/8f342f12630900d651bdfaaadc3dbd31f0ebd234))

- **store**: State the projection lock's real strength
  ([`12f1a40`](https://github.com/marcinpsk/nso-adapter/commit/12f1a40d43951140dd810564a8a45c096bf62ac9))

### Features

- **actions**: Barrier actions take the generation they act on
  ([`23cd830`](https://github.com/marcinpsk/nso-adapter/commit/23cd830266e925f5043866f2c153848447e2c440))

- **apply**: The Apply POST carries its durable attempt identity
  ([`bce5486`](https://github.com/marcinpsk/nso-adapter/commit/bce54865690562db3797dcd3fbded0b78896b6e9))

- **core**: Head-coverage advancement and truthful abandon identity
  ([`e3b55a6`](https://github.com/marcinpsk/nso-adapter/commit/e3b55a6587a9dc93cf65f3a167fb82f68f42e1b0))

- **core**: One job-construction seam and no recovery takeover
  ([`425df74`](https://github.com/marcinpsk/nso-adapter/commit/425df74307533a6f6d6257e1cfda3e0eb3093f46))

- **evidence**: Durable apply attempts and generation carrier snapshots
  ([`4e19909`](https://github.com/marcinpsk/nso-adapter/commit/4e1990958617e22a0a63ae36bb6997a765f104b3))

- **store**: Job queue classes - coalescible column, checks, index, trigger
  ([`87f1489`](https://github.com/marcinpsk/nso-adapter/commit/87f1489a445c0edea14fddf67e4f44015a3d0386))

### Performance Improvements

- **store**: Index deployment_apply_attempt.device_id
  ([`60a8dd7`](https://github.com/marcinpsk/nso-adapter/commit/60a8dd79fbbd28f34f5d2296c5d0a72113720815))

### Refactoring

- **sweep**: Attach reissue generations through the job choke point
  ([`efa10ac`](https://github.com/marcinpsk/nso-adapter/commit/efa10acce9c9703a7f34206e5fdb4afed1af9460))

### Testing

- Classify every Job fixture and reconcile shapes the schema now forbids
  ([`859767c`](https://github.com/marcinpsk/nso-adapter/commit/859767c1b9e3f63ea547672dbdf64f4d704383f1))

- Probe the projection writer's NO KEY UPDATE wait
  ([`d55470b`](https://github.com/marcinpsk/nso-adapter/commit/d55470baaca1975d74f361a73e7e24b5c858cde7))

- Tighten adapter review coverage
  ([`17bdb31`](https://github.com/marcinpsk/nso-adapter/commit/17bdb31c3fa28ca1e566ba1253099010d67092d4))

- **api**: Enforce canonical barrier responses
  ([`6b4d871`](https://github.com/marcinpsk/nso-adapter/commit/6b4d871bb1996895f8929e1dc5e7497f9c8e3fc1))

- **api**: Pin the json_invalid envelope for syntactically invalid bodies
  ([`03589c5`](https://github.com/marcinpsk/nso-adapter/commit/03589c563701c7103c10905dc68a58ce60eb5d9d))

- **apply**: Seed immutable worker generations
  ([`6e2e2b5`](https://github.com/marcinpsk/nso-adapter/commit/6e2e2b5de9f8e8a4ca54d1dc6acf694acef280da))

- **generation**: Cancel the starting task when the yield assertion fails
  ([`ee22866`](https://github.com/marcinpsk/nso-adapter/commit/ee22866894e380788e69b363c13dd8cf39012e0f))

- **generation**: Classify settlement carriers
  ([`5fd6f05`](https://github.com/marcinpsk/nso-adapter/commit/5fd6f05ce408d76308e622f06d0b8703fec033bb))

- **generation**: Clean up concurrent recovery tasks
  ([`0e991d7`](https://github.com/marcinpsk/nso-adapter/commit/0e991d788d28ff63b91fe79d64dc83204bd175de))

- **generation**: Pin the yield test's failure-path cleanup
  ([`5d01a8d`](https://github.com/marcinpsk/nso-adapter/commit/5d01a8d691b2ba0a09315d297042ea68bc372abc))

- **store**: Coalescible-immutability trigger suite
  ([`bac901e`](https://github.com/marcinpsk/nso-adapter/commit/bac901eff77094285cefa865e086625437c3d678))

- **store**: Finish the pg_provisioner fixture rename at this level
  ([`1c14613`](https://github.com/marcinpsk/nso-adapter/commit/1c146131c6a416c05ea4182bbe97cd60794d5868))

- **store**: Finish the pg_provisioner fixture rename at this level
  ([`0fa2500`](https://github.com/marcinpsk/nso-adapter/commit/0fa25003b050b8d12bcfdfe54ac51bfacdfdba92))


## v1.1.0 (2026-08-29)

### Bug Fixes

- **api**: Declare ActionApplyGenerationOut.job_id non-null
  ([`8a63c66`](https://github.com/marcinpsk/nso-adapter/commit/8a63c663dd02c1b38509f660e7c8dc600beb2134))

- **api**: Route promotion refusal through error factory
  ([`5acf1ee`](https://github.com/marcinpsk/nso-adapter/commit/5acf1ee8e76c8c696a3b56318515398a5a193144))

- **api**: Skipped_detail is required and serialized on the Apply response
  ([`8c857c3`](https://github.com/marcinpsk/nso-adapter/commit/8c857c39a18bfdc3563937fe3f8f1cf1697eb08c))

- **apply**: Order the backfill skip after sequence match
  ([`84c45de`](https://github.com/marcinpsk/nso-adapter/commit/84c45de672ab2b357776a5653b34749e7926c461))

- **apply**: Preserve error response contract
  ([`0883596`](https://github.com/marcinpsk/nso-adapter/commit/0883596cb282497ac0f51689c9f4abb5db85773b))

- **compose**: Mount postgres volumes at the 18+ parent directory
  ([`4fba8c8`](https://github.com/marcinpsk/nso-adapter/commit/4fba8c891f557a455c290f072d5c247467c041c4))

- **contract**: Include provenance refusal reason
  ([`e76c97d`](https://github.com/marcinpsk/nso-adapter/commit/e76c97dae091f241825175399782e667d4128f44))

- **generation**: Carry interface execution into successors
  ([`c0167cf`](https://github.com/marcinpsk/nso-adapter/commit/c0167cffd7ffdb0303c3f6d7942922e12ba3f50d))

- **generation**: Close document execution gaps
  ([`08ef84a`](https://github.com/marcinpsk/nso-adapter/commit/08ef84adf9c276745753dddadd58e58d0256a705))

- **generation**: Complete writer settlement admission
  ([`e85b5c6`](https://github.com/marcinpsk/nso-adapter/commit/e85b5c635261756ff84adf4a02671c2e5fde540d))

- **generation**: Drop the stale authorized_streams export
  ([`ecfdca3`](https://github.com/marcinpsk/nso-adapter/commit/ecfdca3979d279b517e35066c15249bb95ca7de6))

- **generation**: Harden document boundaries
  ([`7cfd932`](https://github.com/marcinpsk/nso-adapter/commit/7cfd93212823a104a3882f886d4c9b971ed5529c))

- **generation**: Preserve empty document sections
  ([`2bf61fb`](https://github.com/marcinpsk/nso-adapter/commit/2bf61fb05c66fa705ca5b6f378eb92ec8eed7f67))

- **generation**: Scope interface eligibility to its promotion
  ([`81bb121`](https://github.com/marcinpsk/nso-adapter/commit/81bb12191bac7b7b46ce73f1756efa55f018e32b))

- **l2**: Count removal generations without the retired metadata-clear signal
  ([`264dd9b`](https://github.com/marcinpsk/nso-adapter/commit/264dd9bd1c78250bb913a92c0d7627626f4bd9d0))

- **openapi**: Preserve push sequence bound
  ([`c99ec77`](https://github.com/marcinpsk/nso-adapter/commit/c99ec778c84b92ba1e3e2dd9487fc60f045aca84))

- **projection**: Keep correlation-only edits out of the apply delta
  ([`b6d9b67`](https://github.com/marcinpsk/nso-adapter/commit/b6d9b6704c1e8f9c70308c9789d384fa7b4aba68))

- **promotion**: Harden manual apply boundaries
  ([`b92e608`](https://github.com/marcinpsk/nso-adapter/commit/b92e608bbdb8e63cc29989225f651f3b64199c88))

- **removal**: Fail closed on a generationless static-route force job
  ([`ee758c6`](https://github.com/marcinpsk/nso-adapter/commit/ee758c606b08597e796adc8dc9a109a10347b348))

- **removal**: Refuse force promotes before any store work
  ([`dbef8f4`](https://github.com/marcinpsk/nso-adapter/commit/dbef8f43cb2204bdb90df44c2a51343d94545420))

- **removal**: Refuse generation-only arguments on a force removal
  ([`5c28853`](https://github.com/marcinpsk/nso-adapter/commit/5c28853aba58115b2bc1cfc23a256d89fcf63f9b))

- **removal**: Reject cohort on force reissue
  ([`b93810b`](https://github.com/marcinpsk/nso-adapter/commit/b93810bd7ca6b0eb81276d26fb15529560f1faa5))

- **removal**: Tighten promotion-context invariants and the lock probe
  ([`a86cd2b`](https://github.com/marcinpsk/nso-adapter/commit/a86cd2b96a59a7a7a7dc48cd38f0b0634f6f2bb4))

- **review**: Resolve branch 24 findings
  ([`9f01870`](https://github.com/marcinpsk/nso-adapter/commit/9f01870dd41ffc403a342febfc80b1473ce196e7))

- **review**: Resolve branch 26 findings
  ([`dbc6e15`](https://github.com/marcinpsk/nso-adapter/commit/dbc6e15af123b2f4e70274e8b9ec7b4c51734c94))

- **stack**: Preserve final helper seams
  ([`c64679d`](https://github.com/marcinpsk/nso-adapter/commit/c64679dfba3aae7a2224bb2c91d1880c3af97c5e))

- **static-route**: Normalize replay identity
  ([`e7225b8`](https://github.com/marcinpsk/nso-adapter/commit/e7225b827fe744adf26e8d709decdcc119c9ff4d))

- **static-route**: Refuse a generationless removal job on every scope
  ([`182a1cd`](https://github.com/marcinpsk/nso-adapter/commit/182a1cd0d83d6d7bbe838bca5d01c3f9805bdffd))

- **types**: Satisfy the mypy gate after rebasing onto develop
  ([`54e6071`](https://github.com/marcinpsk/nso-adapter/commit/54e6071dc85467790eca2a2121334be27f27939f))

- **types**: Satisfy the mypy gate after rebasing onto develop
  ([`0fde500`](https://github.com/marcinpsk/nso-adapter/commit/0fde500564ca0b7d73ccf3b3dfc06919f6922155))

### Code Style

- **api**: Format promotion error regression
  ([`e407c86`](https://github.com/marcinpsk/nso-adapter/commit/e407c865a9301761ade628bb63c2157eb8e06306))

### Documentation

- **api**: Clarify explicit apply boundary
  ([`1e243bd`](https://github.com/marcinpsk/nso-adapter/commit/1e243bda29990d6d3ed9b8eb4511df60bd88363e))

- **api**: Distinguish document-executed removals from live-store reissues; unambiguous
  skipped_detail presence
  ([`ecf7070`](https://github.com/marcinpsk/nso-adapter/commit/ecf7070a82dd166c6921e55a01fe09c368167610))

- **api**: Name the backfill removal exception
  ([`32bf196`](https://github.com/marcinpsk/nso-adapter/commit/32bf196237b070a46ad54fb44eb86fa23177bc48))

- **api**: Name the static-route store-only removal exception
  ([`753cd60`](https://github.com/marcinpsk/nso-adapter/commit/753cd60daefbbd77d1956409dca28b8708df1481))

- **api**: Update explicit apply sections
  ([`1338699`](https://github.com/marcinpsk/nso-adapter/commit/1338699a71be8e03c149a0067740b9eab682a6c1))

- **contract**: Document the skipped_detail response member
  ([`02819ef`](https://github.com/marcinpsk/nso-adapter/commit/02819efba93e23276606e663f5af6d8e92c2aeb1))

- **contract**: Name all three removal-execution outcomes
  ([`46bac11`](https://github.com/marcinpsk/nso-adapter/commit/46bac11599334a7cc237a2979f16576452309533))

- **contract**: Scope the empty-list detach rule to non-backfill pushes
  ([`cdc7f58`](https://github.com/marcinpsk/nso-adapter/commit/cdc7f5832c297cc5c517e73281ac2d45467df71c))

- **contract**: State the real action-apply chain order
  ([`18dba93`](https://github.com/marcinpsk/nso-adapter/commit/18dba93cf6d4b985e9c44c520a51a8b4aef5cfe8))

- **projection**: Correct manual apply set relation
  ([`0d4075f`](https://github.com/marcinpsk/nso-adapter/commit/0d4075f28d541f0d74a48186666e66c80a5b4e50))

### Features

- **1558**: Atomic action-apply promotion with generation chains (slice 2a)
  ([`47590bc`](https://github.com/marcinpsk/nso-adapter/commit/47590bc281a5fb1becd11cd999091c6b86f775cc))

- **1558**: Device generations listing for chain-aware consumers
  ([`73ee4e1`](https://github.com/marcinpsk/nso-adapter/commit/73ee4e1f1010e9911ff5bc0eeac8e45788d732ab))

- **1558**: Document execution for bgp
  ([`b279abc`](https://github.com/marcinpsk/nso-adapter/commit/b279abc86fffce3937c368ff6e487ad36699b9a8))

- **1558**: Document execution for eight sections + request-atomic cohorts
  ([`c63a45c`](https://github.com/marcinpsk/nso-adapter/commit/c63a45cc59cfc678112cbf4174547f89104a2684))

- **1558**: Document execution for interface_config and the ip lane
  ([`62d32f9`](https://github.com/marcinpsk/nso-adapter/commit/62d32f967734457357eee105a8e5af069cbf75ab))

- **1558**: Document execution for snmp and logging
  ([`cedb524`](https://github.com/marcinpsk/nso-adapter/commit/cedb5243be27b55e0284f3ca502acb93d18ae40e))

- **1558**: Document execution for static_route completes the partition
  ([`786f5d4`](https://github.com/marcinpsk/nso-adapter/commit/786f5d4fade8240bb965b9158e967b4571838dbb))

- **apply**: Report a backfill-only receipt with its own skip code
  ([`3c12001`](https://github.com/marcinpsk/nso-adapter/commit/3c120013aebfbc072cf32c2983d3b6cac8394835))

- **static-route**: Require deleted_routes on the intent PUT
  ([`dc3405c`](https://github.com/marcinpsk/nso-adapter/commit/dc3405c718b72fd1c994a18e7feeb342f50c6a24))

### Performance Improvements

- **receipt**: Index deletion-restore lookups once per table
  ([`63fc23a`](https://github.com/marcinpsk/nso-adapter/commit/63fc23ad46482a11e0f28845d097bc91c14aac8a))

### Refactoring

- **intent**: Export require_attach_to_job and narrow its pragma
  ([`b7e4fff`](https://github.com/marcinpsk/nso-adapter/commit/b7e4fffb3c9b67e9b86dadbc4b347c22e02389ce))

- **removal**: Collapse the live-store accepted reads
  ([`f19fed7`](https://github.com/marcinpsk/nso-adapter/commit/f19fed7b45c9fa818412b7d04307522faf59a01d))

- **removal**: Route _replacement_rows through _accepted_rows
  ([`26b6e70`](https://github.com/marcinpsk/nso-adapter/commit/26b6e70086aa1bd24a2a907a60f35b13d2ddbcdd))

- **static-route**: Share one clear-candidate rule
  ([`bad2b95`](https://github.com/marcinpsk/nso-adapter/commit/bad2b9579a33fd8e816a5f32d9694fdfd26bb557))

### Testing

- Drop the time import left unused by the lock-wait resolution
  ([`cdeffbd`](https://github.com/marcinpsk/nso-adapter/commit/cdeffbd4f7458370889cf23ace662ae5220485e0))

- Replace the remaining iteration-count waits with deadlines
  ([`cd8f969`](https://github.com/marcinpsk/nso-adapter/commit/cd8f9695f7e7f1e7c5ac29861e0082b95cc51844))

- **api**: Exercise promotion refusal dispatch
  ([`3f0192a`](https://github.com/marcinpsk/nso-adapter/commit/3f0192af3b2fd4a10e263444aa8f407bf0d11ea7))

- **apply**: Pin both interface apply_unexecutable reasons
  ([`75c276f`](https://github.com/marcinpsk/nso-adapter/commit/75c276f8f941c930dc30b4c48ef3ee3427838a17))

- **apply**: Wait on a deadline, not an iteration count
  ([`03c86bd`](https://github.com/marcinpsk/nso-adapter/commit/03c86bdee61b4605ccda8de27eb5d2cdf1405e00))

- **apply**: Widen the live-read gate at its source module
  ([`6060947`](https://github.com/marcinpsk/nso-adapter/commit/6060947954aad5ad9922f635168c2edbfc905098))

- **generation**: Drop superseded apply cases
  ([`0e866bd`](https://github.com/marcinpsk/nso-adapter/commit/0e866bd1adf44031a4c0a05614a089ae81c408eb))

- **generation**: Refresh lock probe snapshot
  ([`c59687f`](https://github.com/marcinpsk/nso-adapter/commit/c59687ff67fda1864ec3930bc690bfe4e7a7ea4e))

- **projection**: Refuse a well-formed keyless vault reference
  ([`eb1b61a`](https://github.com/marcinpsk/nso-adapter/commit/eb1b61a54a91d65eb330f2eb11188c4359097fc6))

- **protocol**: Stop shadowing the push_seq helper
  ([`b621af9`](https://github.com/marcinpsk/nso-adapter/commit/b621af98f94f7be5933fe696d0e91a9f06e28ae8))

- **receipts**: Assert the transmitted push sequence
  ([`97fa96a`](https://github.com/marcinpsk/nso-adapter/commit/97fa96abf69f24ff0c76c58a56fa8626b8f95d93))

- **removal**: Adapt predicate case to documents
  ([`788bc5f`](https://github.com/marcinpsk/nso-adapter/commit/788bc5f6084c124c09c8c341cbc80c312a40544c))

- **removal**: Pin generation ownership predicate
  ([`c1987c6`](https://github.com/marcinpsk/nso-adapter/commit/c1987c6369a86fbda5741311133dfe5113a0fa60))

- **removal**: State force promotion disposition
  ([`c981885`](https://github.com/marcinpsk/nso-adapter/commit/c981885564e4f9a775abab4676464ffa73286274))

- **removal**: State reissue promotion disposition
  ([`5b0b9bb`](https://github.com/marcinpsk/nso-adapter/commit/5b0b9bbfe60b80b5b83535e156ed0331241103a9))

- **review**: Separate the document slot from the stamp slot
  ([`3af124d`](https://github.com/marcinpsk/nso-adapter/commit/3af124dc18d24aecb6656ea59a58d5a0b4811b55))

- **static-route**: Cover null deleted routes
  ([`72ba063`](https://github.com/marcinpsk/nso-adapter/commit/72ba063cdee0d16bc75c2c044f657fdd11f9bdb6))

- **static-route**: Cover per-object deletion rollback
  ([`b8d10c1`](https://github.com/marcinpsk/nso-adapter/commit/b8d10c17e4b7f52ee77117e580c3ddf74f20455c))

- **static-route**: Record removal execution fixture
  ([`de633e9`](https://github.com/marcinpsk/nso-adapter/commit/de633e9a05f2370a3988d0bccb72ac1b8e6b90cb))

- **store**: Assert the cohort index returns on re-upgrade
  ([`368e261`](https://github.com/marcinpsk/nso-adapter/commit/368e2618ff705e4094c3f5e3ad8d5ed6b7beac41))

- **store**: Finish the pg_provisioner fixture rename at this level
  ([`65f20eb`](https://github.com/marcinpsk/nso-adapter/commit/65f20eb920a528e42bcb6cffff5d8aa872c8081e))


## v1.0.0 (2026-08-29)

### Bug Fixes

- Resolve develop review findings
  ([`4b04499`](https://github.com/marcinpsk/nso-adapter/commit/4b0449915168bb5387dd119ba4c1af2bfeab3977))

- **1503**: Bound a deleted_routes lineage at two triples
  ([`083a801`](https://github.com/marcinpsk/nso-adapter/commit/083a801fa3f5578829c1c5e1939634775d350209))

- **1503**: Cohort every promoted generation of one intent request
  ([`6bd24e8`](https://github.com/marcinpsk/nso-adapter/commit/6bd24e858109860b2cc3ad49e7902ccee6922df5))

- **1503**: Scope the settlement barrier to the marking-split cohort
  ([`b3111e6`](https://github.com/marcinpsk/nso-adapter/commit/b3111e6cba680e1199d523520bf66664ffc0ca76))

- **1503**: Stamp a stream revision only when every carrying generation settled
  ([`74647c4`](https://github.com/marcinpsk/nso-adapter/commit/74647c438fdb9fc2d83a9923a0f71c045857bd83))

- **api**: Answer 422 for undecodable intent bodies
  ([`7df09de`](https://github.com/marcinpsk/nso-adapter/commit/7df09deb5c7e748be51568d422092b3c3b9f7851))

- **api**: Redact malformed request modes
  ([`2956e9c`](https://github.com/marcinpsk/nso-adapter/commit/2956e9c57a093c2ea92880b4d8b576e0789db72f))

- **api**: Reject malformed request modes
  ([`8e1a254`](https://github.com/marcinpsk/nso-adapter/commit/8e1a254b0522a115643718f28d8e21eb438e8477))

- **apply**: Hydrate only carried sections
  ([`3b34ca0`](https://github.com/marcinpsk/nso-adapter/commit/3b34ca0848b5017cb2030e68012da25d74be4f0e))

- **backfill**: Reject residual uncorrelated routes
  ([`d2c2ed2`](https://github.com/marcinpsk/nso-adapter/commit/d2c2ed28c38838525266c0c7994fb835d84e8047))

- **db**: Close internal sessions before returning
  ([`77f9999`](https://github.com/marcinpsk/nso-adapter/commit/77f9999e082788bdba09a1e849b86f26957d535e))

- **db**: Preserve pending-clear revision during migration
  ([`1c61085`](https://github.com/marcinpsk/nso-adapter/commit/1c61085846f561eb8c4cc7331565fc8bc09d82cc))

- **db**: Refuse the irreversible pending-clear uniqueness downgrade
  ([`146d5d4`](https://github.com/marcinpsk/nso-adapter/commit/146d5d4a4a367e5af9003dbe5d601392e2a64a13))

- **docs**: Validate the receipt example
  ([`8e23c33`](https://github.com/marcinpsk/nso-adapter/commit/8e23c331666ab431ece9eaa462839850a3c3a5c0))

- **failover**: Never start a flip whose way back is unknown
  ([#1630](https://github.com/marcinpsk/nso-adapter/pull/1630),
  [`b3aed29`](https://github.com/marcinpsk/nso-adapter/commit/b3aed29fcd3ca4d5f77e9e0cf2ed3f6b7b4e70e1))

- **failover**: Stale stuck-markers clear on recovery evidence
  ([`057ac90`](https://github.com/marcinpsk/nso-adapter/commit/057ac9006c2dc1752792dcd1baea792d0245fd2b))

- **generation**: Settle abandoned cohorts
  ([`01aa742`](https://github.com/marcinpsk/nso-adapter/commit/01aa7427b843081a2a90d698544e58d0aee2604a))

- **intent**: Preserve sequence through admission seam
  ([`9049570`](https://github.com/marcinpsk/nso-adapter/commit/90495701130e1b70be02ec32e3c50fbe8685976b))

- **migration**: Chain the settlement-cohort revision off the failback column
  ([`48fe068`](https://github.com/marcinpsk/nso-adapter/commit/48fe068acfa854c5e3417b9c346454ccd82e38d3))

- **migration**: Chain the settlement-cohort revision off the pending-clear table
  ([`bfe437d`](https://github.com/marcinpsk/nso-adapter/commit/bfe437d431757b237ddeaf147d4dd1b4b461b6ca))

- **migration**: Chain the settlement-cohort revision off the pending-clear uniqueness constraint
  ([`4e1e434`](https://github.com/marcinpsk/nso-adapter/commit/4e1e43478a2bd064e448a3deb0a2fd9475e8b50d))

- **migrations**: Freeze the settlement-cohort trigger DDL in its revision
  ([`92142b9`](https://github.com/marcinpsk/nso-adapter/commit/92142b98e3b8a5ae91ddb3bcf145f61994035a3e))

- **removal**: Reject unmarked deleting removals
  ([`3803e33`](https://github.com/marcinpsk/nso-adapter/commit/3803e33d735bea3d4234b39004d858f34b5c544f))

- **removal**: Resolve the single pending-clear row and refuse deferred delete-origin retracts
  ([`0c46c9b`](https://github.com/marcinpsk/nso-adapter/commit/0c46c9be4c0dbf787b2bcec1716e759ea3bbe0ba))

- **review**: Resolve branch 22 findings
  ([`3d327da`](https://github.com/marcinpsk/nso-adapter/commit/3d327da0b22c90c86c1af105876e093bfcf59ce1))

- **static-route**: Acknowledge only identity-carrying backfill rows
  ([`f150483`](https://github.com/marcinpsk/nso-adapter/commit/f1504837b504673df6db251bcff2972546609d7a))

- **static-route**: One acknowledgement renderer and a documented backfill refusal
  ([`f7ba056`](https://github.com/marcinpsk/nso-adapter/commit/f7ba056ac1bf3aff0b39c730dc2de8101d4efbff))

- **store**: Enforce one pending clear per stream
  ([`ddee6b6`](https://github.com/marcinpsk/nso-adapter/commit/ddee6b6647d0b31146b2b08057e67ee1226bb1ef))

- **types**: Pin the settlement-target tuple set for the mypy gate
  ([`2352b2a`](https://github.com/marcinpsk/nso-adapter/commit/2352b2a355bc553c9c7fd18134d8578e99a4d606))

- **types**: Satisfy the mypy gate after rebasing onto develop
  ([`b4a4cb0`](https://github.com/marcinpsk/nso-adapter/commit/b4a4cb0808f1cec00c7a13b9c5fd385b9de322eb))

### Code Style

- Restore the blank-line separation lost in a restack resolution
  ([`6fe6f35`](https://github.com/marcinpsk/nso-adapter/commit/6fe6f351fc13521a8d5c7a047082ab89441e9d61))

### Documentation

- **api**: Correct the receipt route example
  ([`308b0b0`](https://github.com/marcinpsk/nso-adapter/commit/308b0b05f3e7b7346ddeae660b5687c5f9fbcbd7))

- **api**: Define nullable deletion authority
  ([`df0526f`](https://github.com/marcinpsk/nso-adapter/commit/df0526f1642fd259f2318823523ff21e73e27dd2))

- **api**: Exempt store_only pushes from the removal-job rule
  ([`18675b1`](https://github.com/marcinpsk/nso-adapter/commit/18675b140c6002ba8d847b9274597be814cc7095))

- **api**: Name the barrier-action nullable job_id as the common-rule exception
  ([`0873b5c`](https://github.com/marcinpsk/nso-adapter/commit/0873b5cb99808df13ac617885ee5b2d2a2a03f43))

- **api**: State delete_origin in the four-field rule and the order-sensitive receipt identity
  ([`8995e5e`](https://github.com/marcinpsk/nso-adapter/commit/8995e5e27e7013c212bc76194e331ba3bec0fb76))

- **api): pending_clear map is always present; test(generation**: Discriminating auto-apply restore
  ([`cc87500`](https://github.com/marcinpsk/nso-adapter/commit/cc87500b241a092a9ddad1dc2fb9c9d85f4cb27f))

- **contract**: State strict mode parsing and rehome intent-receipts
  ([`3c5ae1f`](https://github.com/marcinpsk/nso-adapter/commit/3c5ae1fde82406676c726eb65898a64c10e92e30))

- **db**: Record teardown leak diagnosis
  ([`4a7f272`](https://github.com/marcinpsk/nso-adapter/commit/4a7f272c2a6fc5f7b064b6d9285fecd0145a8adb))

- **deleted-routes**: Receipts are order-exact, responses order-free
  ([`f3a41e2`](https://github.com/marcinpsk/nso-adapter/commit/f3a41e262c9f87d5c2a8ab511a21b6a538801b4b))

- **static-route**: Separate the recovery GET from a pass receipt
  ([`fbef479`](https://github.com/marcinpsk/nso-adapter/commit/fbef47985ca5367129e067f39e3d5a9d1cbb63df))

- **store**: Correct the settlement_cohort membership comment
  ([`b08f876`](https://github.com/marcinpsk/nso-adapter/commit/b08f87696472d9df057f47b2cf937ecf77af577d))

### Features

- **1503**: GET /api/v1/intent-receipts, the restore path's read surface
  ([`0d8f6e6`](https://github.com/marcinpsk/nso-adapter/commit/0d8f6e6e5141fac1d2b6696e6322c9ed666ef729))

- **1503**: Marking-homogeneous removal jobs (Appendix O chunk O2)
  ([`b653ffd`](https://github.com/marcinpsk/nso-adapter/commit/b653ffdad1cd5b7baed86e4947cfe52fba6cbf37))

- **1503**: Per-object deletion authority and the backfill-only fence pass
  ([`4ffd7de`](https://github.com/marcinpsk/nso-adapter/commit/4ffd7de0180e650d2cfa71e6bf34f57fe8ba4024))

- **1503**: Require X-Push-Seq on every in-protocol intent PUT
  ([`66cf57d`](https://github.com/marcinpsk/nso-adapter/commit/66cf57dcd2fd6f2f14489d3a29c43837690d7d33))

- **removal**: Record deferred pending clears durably per stream
  ([`2113d63`](https://github.com/marcinpsk/nso-adapter/commit/2113d63137e44f3d4378e44a31f2fb144d20d75f))

### Refactoring

- **removal**: Extract the unmarked-deletion refusal helper
  ([`39d9788`](https://github.com/marcinpsk/nso-adapter/commit/39d9788fbe1fd5fd3885cecef333cab20c86ba0a))

- **store**: Align pending-clear column widths
  ([`fa71aef`](https://github.com/marcinpsk/nso-adapter/commit/fa71aefd50cbbf5c5b0bd7ac46a86aa5bf632c4b))

- **tests**: Finish the provisioner rename in test helpers
  ([`4f09783`](https://github.com/marcinpsk/nso-adapter/commit/4f09783db4af2671c58af5781fda9de8ace141af))

### Testing

- Use the shared auth and sequence helpers in the backfill test
  ([`f603fe1`](https://github.com/marcinpsk/nso-adapter/commit/f603fe17e06fb548a35df90efd8455f8c1166c17))

- **api**: Pin authentication precedence over a malformed X-Push-Seq
  ([`c426909`](https://github.com/marcinpsk/nso-adapter/commit/c42690901900b66db1a9d2d0600c17c246436e9c))

- **backfill**: Assert the rolled-back push answers a 500
  ([`ff7578f`](https://github.com/marcinpsk/nso-adapter/commit/ff7578f0fb5184d090a4cb6f3605cc8008beeddc))

- **db**: Identify connections that survive teardown
  ([`2df1176`](https://github.com/marcinpsk/nso-adapter/commit/2df1176a0dd228977f171594e9f61f55ac51b5f3))

- **db**: Scope the timestamp downgrade test below the irreversible migration
  ([`1622565`](https://github.com/marcinpsk/nso-adapter/commit/1622565c7834ca6cdc47112f36a260cf865424a1))

- **fold**: Correct the cohorts-by-job key annotation
  ([`5be7dd5`](https://github.com/marcinpsk/nso-adapter/commit/5be7dd52ce80b03b4429a80259a50f1f44713b18))

- **generation**: Expect no released successor job
  ([`9be7d40`](https://github.com/marcinpsk/nso-adapter/commit/9be7d40e5052d0aff0876b063ff313f65626b686))

- **guard**: Pin the fail-closed flag on a mapping passed to any call
  ([`30ca934`](https://github.com/marcinpsk/nso-adapter/commit/30ca934291be92737e664907283511f39e48d02c))

- **intent**: Key inherited protocol writes
  ([`5934969`](https://github.com/marcinpsk/nso-adapter/commit/593496984c81e5531fd3b32ecca04229ee38ac35))

- **intent**: Pin the always-present pending_clear field in the summary golden
  ([`7f69b76`](https://github.com/marcinpsk/nso-adapter/commit/7f69b76c7fbe9b65c7ad1d12b0e94968b43b95da))

- **receipts**: Pin the stamped generation_id on the wire
  ([`eb2d8ee`](https://github.com/marcinpsk/nso-adapter/commit/eb2d8ee77742a02bde2b315374bd9db9e3dc2d2c))

- **removal**: Pin unmatched carrier rejection
  ([`de72509`](https://github.com/marcinpsk/nso-adapter/commit/de725099d7a33d7173aaa485797b2b3c397ebde7))

- **removal**: Track reissued tombstone authority
  ([`e91e1f2`](https://github.com/marcinpsk/nso-adapter/commit/e91e1f20f411e7b0f60d6f04e300148ff77cec0c))

- **removal**: Use the shared marking constant
  ([`3f65114`](https://github.com/marcinpsk/nso-adapter/commit/3f651142de9cef7be19c31c8609e645cf03e2a38))

- **store**: Assert the backfill column returns on the re-upgrade
  ([`17ec778`](https://github.com/marcinpsk/nso-adapter/commit/17ec778edf034b2f1353d7b2bba634f2820a1209))

- **store**: Assert the cohort column and its allocator return on the re-upgrade
  ([`2f7ed3e`](https://github.com/marcinpsk/nso-adapter/commit/2f7ed3e7e47d1addfa53cf523a0a48efee2298d4))

- **store**: Finish the pg_provisioner fixture rename at this level
  ([`846a43b`](https://github.com/marcinpsk/nso-adapter/commit/846a43b8556e053c2ae93ec8313ac01847f311cc))

- **store**: Prove the sitecustomize injection reached the alembic subprocess
  ([`7b336d1`](https://github.com/marcinpsk/nso-adapter/commit/7b336d1e9ede34647f02d144910e8f3c6b5bd433))


## v0.4.1 (2026-08-28)

### Bug Fixes

- Handle nullable refresh timestamps
  ([`c3e5feb`](https://github.com/marcinpsk/nso-adapter/commit/c3e5feb5eb42348bed86805dd09db9b3f10a87f0))

- Isolate scheduled intent reconciliation errors
  ([`9456b3b`](https://github.com/marcinpsk/nso-adapter/commit/9456b3b486d4024a7e2368e47bbd19355a71f197))

- Resolve mypy-branch review findings
  ([`473c9dd`](https://github.com/marcinpsk/nso-adapter/commit/473c9dd12bc9c70bd96c3d87f0838bde4f542221))

- **failover**: Keep active-OOB liveness running without a primary address
  ([`c391e35`](https://github.com/marcinpsk/nso-adapter/commit/c391e3520ff2a02b39febea6aab5f2db3e199e75))

- **failover**: Read the pre-flip address and refuse an unrevertable failback flip
  ([`8390d99`](https://github.com/marcinpsk/nso-adapter/commit/8390d99f9db6b29d8e32f737cdefd823ff29c8a3))

### Chores

- Add mypy quality gate
  ([`028f7a6`](https://github.com/marcinpsk/nso-adapter/commit/028f7a60ec612a0081f188474db06f547a2ad030))

- Resolve mypy findings
  ([`d6ecfc6`](https://github.com/marcinpsk/nso-adapter/commit/d6ecfc6f98cac29847d95858d70ac7d33fced4ea))

- Widen mypy gate to alembic
  ([`3056217`](https://github.com/marcinpsk/nso-adapter/commit/3056217275326ce36be734726a3503735b4086a7))

- **hooks**: Refuse a stale uv.lock in the pre-push mypy gate
  ([`3ad3fd1`](https://github.com/marcinpsk/nso-adapter/commit/3ad3fd1dbadba3d79341039ff325e554bf62ce9b))

### Refactoring

- Simplify mypy type boundaries
  ([`9097111`](https://github.com/marcinpsk/nso-adapter/commit/90971114a7f8c0680e05a2acaa29d0b8a4cac01d))

### Testing

- Strengthen mypy adoption regressions
  ([`b43afee`](https://github.com/marcinpsk/nso-adapter/commit/b43afee1613e84a131d5dad2d90452968d46787f))


## v0.4.0 (2026-08-25)

### Bug Fixes

- **api**: Answer an unexpected exception with the error envelope
  ([`60b2c8a`](https://github.com/marcinpsk/nso-adapter/commit/60b2c8a9900bb61c0c78f34355d5ee7ff7c64c05))

- **api**: Close validation and logging review gaps
  ([`ecb64fd`](https://github.com/marcinpsk/nso-adapter/commit/ecb64fdcc6c9c1f892467ec07c347685e07fbfed))

- **api**: Correct the static-route replay annotation
  ([`eb5a0df`](https://github.com/marcinpsk/nso-adapter/commit/eb5a0dfca76effbca588d786b08f6fd0466c2f69))

- **api**: Derive runtime error codes from schema
  ([`4f2e98f`](https://github.com/marcinpsk/nso-adapter/commit/4f2e98fd4923bb39691a173fe7d60c7799001270))

- **api**: Keep sequence exceptions out of responses
  ([`b21f51f`](https://github.com/marcinpsk/nso-adapter/commit/b21f51fe666adf22961249e0fe34f1c6446191a4))

- **api**: Log only safe metadata for an unhandled exception
  ([`88edb8f`](https://github.com/marcinpsk/nso-adapter/commit/88edb8f99c12dc9f1c1ca340d316d869df3c3f52))

- **api**: Normalize framework HTTP errors
  ([`e124ee8`](https://github.com/marcinpsk/nso-adapter/commit/e124ee84fb71a998753be98943dbb68bdae9a093))

- **api**: Point error additions to schema
  ([`f25e19c`](https://github.com/marcinpsk/nso-adapter/commit/f25e19ced4f44a80a6a1cc1850ca88604f9a0188))

- **api**: Redact validation inputs
  ([`b3e0966`](https://github.com/marcinpsk/nso-adapter/commit/b3e096601b0bf92091af1323d690548d443d164b))

- **api**: Return only the admitted barrier job
  ([`aa52008`](https://github.com/marcinpsk/nso-adapter/commit/aa5200866ddd49bcf34720dba468a1090b81a62b))

- **api**: Return the released successor job
  ([`a1f4b94`](https://github.com/marcinpsk/nso-adapter/commit/a1f4b944e91f649472297efd9a87cb8089d859ae))

- **api**: Seal the unhandled-exception traceback at the outermost middleware
  ([`7e03945`](https://github.com/marcinpsk/nso-adapter/commit/7e039455979cb01da2b126db07c5ad7eef97c2a6))

- **apply**: Count document send outcomes
  ([`4f87006`](https://github.com/marcinpsk/nso-adapter/commit/4f87006eb8dd43cfb5becd51794236bcb268db0c))

- **apply**: Hydrate only carried document sections
  ([`edaa0da`](https://github.com/marcinpsk/nso-adapter/commit/edaa0da55a5471782e7722d6ac962e61393a2178))

- **bgp**: Enqueue the retracting removal when redistribution fields clear
  ([`4bfca20`](https://github.com/marcinpsk/nso-adapter/commit/4bfca2092a945ff7418250bd315e48db83b72a44))

- **generation**: Clear a terminal job binding before attaching a fresh job
  ([`5fa8d6c`](https://github.com/marcinpsk/nso-adapter/commit/5fa8d6cc20a2b800a0b138e440ca21b85101c5de))

- **generation**: Close admission and outcome gaps
  ([`1f636a4`](https://github.com/marcinpsk/nso-adapter/commit/1f636a4076286ebbf4b49d94d208d59cebb0b836))

- **generation**: Close review admission gaps
  ([`2dd69c7`](https://github.com/marcinpsk/nso-adapter/commit/2dd69c7c6cd703a60ce9f6d4c9570f351d455833))

- **generation**: Harden advancement and immutable DDL
  ([`43b089a`](https://github.com/marcinpsk/nso-adapter/commit/43b089ac51617c54eb0ea84bf575afa1b2a96d73))

- **generation**: Keep queued conflicts truthful
  ([`d93201f`](https://github.com/marcinpsk/nso-adapter/commit/d93201f76f7798cf478c0ad180577d6cdeee591a))

- **generation**: Keep takeover off generation-less queued removals
  ([`fd3f6bc`](https://github.com/marcinpsk/nso-adapter/commit/fd3f6bc35d105c6a7a0d167eb14c7a52b1d377d0))

- **generation**: Reject non-head operator exits
  ([`320b42f`](https://github.com/marcinpsk/nso-adapter/commit/320b42f7cfe72dbd76a142c1cdfe970c86ceb5a0))

- **guard**: Track values mapping provenance
  ([`e713828`](https://github.com/marcinpsk/nso-adapter/commit/e713828c5c0bacc2b3e1003306da3a923df32219))

- **intent**: Centralize delivery admission and job ordering
  ([`a7b4e68`](https://github.com/marcinpsk/nso-adapter/commit/a7b4e685fbfd6438eeb9f05e01859d2e556e4604))

- **migration**: Serialize the removal-quiescence gate with jobs writers
  ([`82d21cd`](https://github.com/marcinpsk/nso-adapter/commit/82d21cd4cee16602926ec061688e61d20c7960df))

- **migrations**: Freeze the deployment-generation trigger DDL in its revision
  ([`fd8ddde`](https://github.com/marcinpsk/nso-adapter/commit/fd8ddde3053947ec05d41a63dc06a92ccd3ac741))

- **projection**: Give section_models the siblings' error contract
  ([`0cbdd72`](https://github.com/marcinpsk/nso-adapter/commit/0cbdd724d3c3cf88f7038c35cd6aade62b9ec68b))

- **projection**: Refuse a document row without its primary key
  ([`0d60bce`](https://github.com/marcinpsk/nso-adapter/commit/0d60bce48174b4e33d851104ccb7b35aa9f2f51a))

- **removal**: Preserve tombstone authority across retries
  ([`4e1c99e`](https://github.com/marcinpsk/nso-adapter/commit/4e1c99eaba93760d6bb29b724ec40460f6b8169a))

- **review**: Harden generation boundaries
  ([`6c25129`](https://github.com/marcinpsk/nso-adapter/commit/6c25129df06c01fd11f1fada32800eee73e15e3c))

- **review**: Pin the injected rejection and scope the action contract
  ([`fe88dcd`](https://github.com/marcinpsk/nso-adapter/commit/fe88dcd1b59e0067d4676c9a8fd33855e2c66e9c))

- **review**: Truthful trace-context doc and deterministic test fixtures
  ([`342f03d`](https://github.com/marcinpsk/nso-adapter/commit/342f03d36dcbfe75e0a88553f37fdbc6cfa44c52))

- **route-policy**: Enqueue auto-apply generation
  ([`d9ca81b`](https://github.com/marcinpsk/nso-adapter/commit/d9ca81bffb1d8cd861894124914205cc114af15a))

- **tests**: Omit SQL from teardown diagnostics
  ([`c2c5926`](https://github.com/marcinpsk/nso-adapter/commit/c2c5926d9e24413bfa53f857452afc5826c24618))

- **tombstone**: Include a divergent deployed_key in the sweep fallback removal set
  ([`5a64663`](https://github.com/marcinpsk/nso-adapter/commit/5a646634f1d7bc74ce7b45e92887cfda16f1de8b))

- **worker**: Log the exception type, not its text
  ([`a2aa856`](https://github.com/marcinpsk/nso-adapter/commit/a2aa8562e34d3bd8ece4fdbe6729b5a5180129ff))

### Chores

- **ci**: Bump astral-sh/setup-uv in the actions group
  ([`3a4a62a`](https://github.com/marcinpsk/nso-adapter/commit/3a4a62af3f86fec4d3d44d23cbf9b76d5163ab08))

- **ci**: Bump the actions group with 2 updates
  ([`1891c52`](https://github.com/marcinpsk/nso-adapter/commit/1891c52232e535732eab1c4a0d981c1a201618e7))

- **deps**: Bump the python-minor-patch group with 2 updates
  ([`a607e93`](https://github.com/marcinpsk/nso-adapter/commit/a607e93b5f0976712c41c5d2ccf5d50d65d83431))

- **deps**: Bump the python-minor-patch group with 4 updates
  ([`fc5fec0`](https://github.com/marcinpsk/nso-adapter/commit/fc5fec07730c9873a59724ec2135c7eadb70405f))

- **test**: Cap auto-detected xdist workers at 8
  ([`659ab0e`](https://github.com/marcinpsk/nso-adapter/commit/659ab0e2dfdd09eebf8e0efbe9c3c6e0f1eef38c))

- **test**: Run the suite on xdist workers by default
  ([`1da2ad6`](https://github.com/marcinpsk/nso-adapter/commit/1da2ad6176e175199ff590c63cd31d8e8123a5ef))

### Continuous Integration

- Audit GitHub Actions with zizmor in pre-commit and CI
  ([`b2146c8`](https://github.com/marcinpsk/nso-adapter/commit/b2146c87369aa7d0d7f98d734204ad947b7d9853))

- Fail on lockfile drift instead of silently rewriting it
  ([`c40592b`](https://github.com/marcinpsk/nso-adapter/commit/c40592b7fdc9d6967c0390ccf5e9cc5010ef3223))

### Features

- **1558**: Deployment-generation and promotion foundation
  ([`50bb078`](https://github.com/marcinpsk/nso-adapter/commit/50bb078d435a51dfa7529ce4740c52288f01ba41))

- **receipts**: Stamp the generation each intent push authorized
  ([`2e67874`](https://github.com/marcinpsk/nso-adapter/commit/2e6787425bf6af9b2e66b1ae0d09e1dded616a2e))

### Refactoring

- **generation**: Export the blocked-status set
  ([`2a81379`](https://github.com/marcinpsk/nso-adapter/commit/2a8137994e8e405410e15d23c2579097f826c74b))

- **isis**: Reuse the auto-apply helper in the flex-algo route
  ([`f977459`](https://github.com/marcinpsk/nso-adapter/commit/f9774598b75fb888c9f45bad103d9897f32d5aaf))

### Testing

- Drop the dead _vlan name and clear every projection cache
  ([`3b4c198`](https://github.com/marcinpsk/nso-adapter/commit/3b4c19886a0fbc1d564775ceb799f20f4a8729c9))

- Enforce the zizmor parity claim and three review-driven guards
  ([`cf6204c`](https://github.com/marcinpsk/nso-adapter/commit/cf6204cbe903ae3ec1881c29d5ace05dba951616))

- Resolve PR #18 review findings
  ([`fffae05`](https://github.com/marcinpsk/nso-adapter/commit/fffae05c2a5e50ebb8e81d570a76d6d32c28dcd2))

- **api**: Pin generation action responses
  ([`b3464e9`](https://github.com/marcinpsk/nso-adapter/commit/b3464e9d13c4ad00a477d1b75a388c364ea3f0d1))

- **db**: Let the teardown guard wait out disposal latency
  ([`eefef15`](https://github.com/marcinpsk/nso-adapter/commit/eefef1502bc23d55e4a12ae5ac815992a185d90f))

- **flake**: Remove the two timing flakes that CPU contention decides
  ([`8d3c678`](https://github.com/marcinpsk/nso-adapter/commit/8d3c678133d57070d59e89399e3facec4cb21c83))

- **generation**: Bound race below lock timeout
  ([`4ef7403`](https://github.com/marcinpsk/nso-adapter/commit/4ef740394daefa55aef330d99ffcbe32796d2cc6))

- **generation**: Make the lock-overlap windows deterministic
  ([`90d7c4f`](https://github.com/marcinpsk/nso-adapter/commit/90d7c4fc98a7deda01720d6a4db58a1454ad5d64))

- **generation**: Prove the contention window without a timing sleep
  ([`413e77b`](https://github.com/marcinpsk/nso-adapter/commit/413e77bda3cdeb09118ecbbad72f229d842cab24))

- **generation**: Strengthen protocol review coverage
  ([`2fe8af5`](https://github.com/marcinpsk/nso-adapter/commit/2fe8af5d1da6e9223d76365d5e0cb30ee21d649a))

- **guards**: Detect named-expression mappings in terminal-write scan
  ([`48dabf5`](https://github.com/marcinpsk/nso-adapter/commit/48dabf53d740301c08717a1b426bf706de4ea2a4))

- **guards**: Flag a walrus mapping bound outside the values call
  ([`77ed342`](https://github.com/marcinpsk/nso-adapter/commit/77ed342a7b22b10a705e2ee0d1180a46ac10e34a))

- **interface-ip**: Assert every seeding PUT lands
  ([`f386395`](https://github.com/marcinpsk/nso-adapter/commit/f386395fcc9fb9af3cca44c99be0a36fde1c99ad))

- **receipts**: Cover unpacked terminal writes
  ([`2d1d991`](https://github.com/marcinpsk/nso-adapter/commit/2d1d991415d67b16ed1f1cc188286d6154f6aea1))

- **release**: Parse the workflow instead of substring-matching build: true
  ([`bc36808`](https://github.com/marcinpsk/nso-adapter/commit/bc368087df0c418c8667a0aae371b0212d0c4149))

- **removal**: Isolate the vault fixture from collection order
  ([`abaeaac`](https://github.com/marcinpsk/nso-adapter/commit/abaeaac1d1c973dc1b4de17a69770689c4d1bf3b))

- **removal**: Seed force jobs through the reissue generation
  ([`6532bac`](https://github.com/marcinpsk/nso-adapter/commit/6532bace8ecd570ec7edd2f41fc0f36733c9572f))

- **review**: Check the outer static-route handler for note_write too
  ([`605961f`](https://github.com/marcinpsk/nso-adapter/commit/605961f1b6666de67fd6d2c07877e1a2e446be06))

- **settle-token**: Exercise the write barrier with a device-writing job
  ([`f5590e8`](https://github.com/marcinpsk/nso-adapter/commit/f5590e86d8f7b06e94b34507eb8c169855cca1f6))

- **static-route**: Prove the claim guard precedes the body
  ([`1dcc28c`](https://github.com/marcinpsk/nso-adapter/commit/1dcc28cf523f043404237532095c572d37d27f52))

- **store**: Assert every dropped object returns on the re-upgrade
  ([`f307014`](https://github.com/marcinpsk/nso-adapter/commit/f30701498484ad8e80db5e7339fa00144db65188))

- **store**: Drop the dead sitecustomize from the historical DDL-freeze test
  ([`c510b62`](https://github.com/marcinpsk/nso-adapter/commit/c510b62417ee83d9974e0d199a288c34c80ddae9))

- **store**: Make the historical DDL-freeze test discriminating at this level
  ([`c12d27c`](https://github.com/marcinpsk/nso-adapter/commit/c12d27c8fcf0767ec9009b9ff8b01f61b36a65d5))

- **store**: State both freeze discriminators in the docstring
  ([`db6fac3`](https://github.com/marcinpsk/nso-adapter/commit/db6fac34c785fa20a561f79e3aefa57bfd314142))


## v0.3.0 (2026-08-10)

### Bug Fixes

- **api**: Bind the settlement cursor and the status filter to their page shapes
  ([`c4a1a64`](https://github.com/marcinpsk/nso-adapter/commit/c4a1a64c4e90f454b2d6241ea1dc6ec09c23bff9))

- **apply**: Keep exception text out of the persisted failure items
  ([`8d76852`](https://github.com/marcinpsk/nso-adapter/commit/8d76852f91c9cc51c1fb3d80f99c2b4b781ee526))

- **core**: Persist client-safe job errors, never raw exception text
  ([`3170d80`](https://github.com/marcinpsk/nso-adapter/commit/3170d80e7132bacc7bcee47e6ef0e89ada12304a))

- **jobs**: Branch on the terminal CAS in the sync and connect success paths
  ([`7c43b82`](https://github.com/marcinpsk/nso-adapter/commit/7c43b82296b657cd623a59525f7ee3abf4c507a4))

- **jobs**: Discard the transaction when the terminal CAS is refused
  ([`fbecb7f`](https://github.com/marcinpsk/nso-adapter/commit/fbecb7f0ff32edf2df51591f7de237f38890e936))

- **jobs**: Name the execution on provision's device-busy failure
  ([`ab05ec4`](https://github.com/marcinpsk/nso-adapter/commit/ab05ec43049ada6fb17339ec10db917b7c16e8ed))

- **jobs**: Route a failed settlement allocation through the no-second-write path
  ([`2dd1629`](https://github.com/marcinpsk/nso-adapter/commit/2dd16293ddf6b051dba6c3017efa677c6c9b302d))

- **scripts**: Keep secret-adjacent text out of validation output
  ([`3bf8083`](https://github.com/marcinpsk/nso-adapter/commit/3bf8083e99abaae2edf693d68bf35a8d98420ecc))

### Chores

- **deps**: Bump the python-minor-patch group across 1 directory with 7 updates
  ([`29adc17`](https://github.com/marcinpsk/nso-adapter/commit/29adc17bf6cf52269ddcf793d0f7607bce19bb5c))

- **deps**: Update setuptools requirement from >=74 to >=83.0.0
  ([`754f3cf`](https://github.com/marcinpsk/nso-adapter/commit/754f3cf12c9f27ef0360f66c0ee7d3978fc1b35c))

- **deps**: Update sqlalchemy[asyncio] requirement
  ([`647e2f4`](https://github.com/marcinpsk/nso-adapter/commit/647e2f47840c02bf67d4eb71236f01a14edb2b52))

### Continuous Integration

- **release**: Bound the release uv install to the 0.12 series
  ([`f06fb8b`](https://github.com/marcinpsk/nso-adapter/commit/f06fb8b44df4658ef3eed78ae1f09c0eb388ba55))

- **release**: Publish sdist and wheel to PyPI via trusted publishing
  ([`e3736b2`](https://github.com/marcinpsk/nso-adapter/commit/e3736b292778e18a87397d8e384212a6caa5e95a))

- **release**: Sync uv.lock's own version into the release commit
  ([`c622c53`](https://github.com/marcinpsk/nso-adapter/commit/c622c53b353b23bd5e150365c37be06009e67b92))

### Documentation

- **api-contract**: Document the ordered settlement feed and its cursor rules (Appendix S, S7)
  ([`f5538ca`](https://github.com/marcinpsk/nso-adapter/commit/f5538cab3ed434f09c11c93a5ab5c2ee3404eb7e))

- **guidelines**: State the notification-lane exception and the error-surface layering
  ([`2760e20`](https://github.com/marcinpsk/nso-adapter/commit/2760e20ed639d80e18a7208b7d61d19c995948e4))

- **guidelines**: The notification payload is one documented identifier
  ([`59f2ffa`](https://github.com/marcinpsk/nso-adapter/commit/59f2ffa65a94d98162ddf1939b03a86054fef579))

### Features

- **jobs**: Add the run-attempt token and one terminal writer (Appendix S, S1)
  ([`4ed0f9b`](https://github.com/marcinpsk/nso-adapter/commit/4ed0f9bcc60fcb4f7f9fdc02329b8710b7659e35))

- **jobs**: Allocate a per-device settlement sequence on every terminal write (Appendix S, S2)
  ([`77cdb65`](https://github.com/marcinpsk/nso-adapter/commit/77cdb65e0393d7ad0b1ec4dace7f0efd73f428e5))

- **jobs**: Serve the ordered settlement feed and validate it (Appendix S, S3)
  ([`ea77c7e`](https://github.com/marcinpsk/nso-adapter/commit/ea77c7e11cb963f68d80a7d0d3f666d1ed5ab633))

### Refactoring

- **worker**: Route the crash envelope through error_envelope
  ([`9e305db`](https://github.com/marcinpsk/nso-adapter/commit/9e305db501c27ee5eb9f78dbcd78296f927b7ca2))

### Testing

- **api**: Walk nested included routers when asserting get_read_db injection
  ([`11b1f2c`](https://github.com/marcinpsk/nso-adapter/commit/11b1f2c35831cce33272c639b881cd595d1d7253))

- **apply**: Pin the sanitized crash envelope on last_apply_error
  ([`d73d836`](https://github.com/marcinpsk/nso-adapter/commit/d73d836e72cc05e4b1da8731136f843e8bcbed33))

- **guards**: Close str.format repr and values-mapping analyzer gaps
  ([`6dfb2c9`](https://github.com/marcinpsk/nso-adapter/commit/6dfb2c960c11aec89da16ed559ea3c962a309679))

- **guards**: Close the mapping, f-string repr, and locale-encoding gaps
  ([`70d1c95`](https://github.com/marcinpsk/nso-adapter/commit/70d1c95a610182c61a231bde61ddf55c5674e191))

- **settlement**: Tighten predicate fidelity, bound the alembic subprocess, fix a dead assertion
  message
  ([`5bbff85`](https://github.com/marcinpsk/nso-adapter/commit/5bbff85285a3b4289e58d4683505b01c7ae000a0))


## v0.2.1 (2026-08-04)

### Bug Fixes

- **tests**: Mask the release version in the OpenAPI snapshot gate
  ([`a2543fb`](https://github.com/marcinpsk/nso-adapter/commit/a2543fb338f474a224e179bfd83ea721c7ed4daa))

### Chores

- **deps**: Bump postgres from 16-alpine to 18-alpine
  ([`4c9abde`](https://github.com/marcinpsk/nso-adapter/commit/4c9abdeba66b26b77c6a84e70a7df0f4b71b4635))

- **deps**: Bump python from 3.12-slim to 3.14-slim
  ([`c0808d5`](https://github.com/marcinpsk/nso-adapter/commit/c0808d5d43a9867c7769c7dea0ebd90f8b5c0436))

- **deps**: Bump structlog from 25.5.0 to 26.1.0
  ([`067bb9b`](https://github.com/marcinpsk/nso-adapter/commit/067bb9b3775526e8ab295526f35ac86a79410ddc))

### Continuous Integration

- Pin all actions to latest release SHAs with accurate version comments
  ([`e39c913`](https://github.com/marcinpsk/nso-adapter/commit/e39c9130c5d4d6c1a922cd0bf29950a439162ff8))


## v0.2.0 (2026-08-04)

### Bug Fixes

- **ci**: Harden workflows and validate image runtime
  ([`b682926`](https://github.com/marcinpsk/nso-adapter/commit/b682926f616356dfe7316c595d63fdc995540e1c))

- **core**: Close the codex findings on the static-route PUT
  ([`635253c`](https://github.com/marcinpsk/nso-adapter/commit/635253c11a179a4500c8cc0edcd37ef9e085a11d))

- **core**: Close the ownership gaps codex found in the provision guard
  ([`df35c2a`](https://github.com/marcinpsk/nso-adapter/commit/df35c2ab38bc192b640e4a0b0c1d6df5b24bf9a9))

- **core**: Coalesce a requeue with its queued successor; grant shutdown grace
  ([`8470d28`](https://github.com/marcinpsk/nso-adapter/commit/8470d28c83df624a336a690aa44dfca872797867))

- **core**: Drop the authorityless removal PUT and the racing reclaim kick
  ([`364822b`](https://github.com/marcinpsk/nso-adapter/commit/364822bae262bcf3a0d0df9013e585f2ea5a59a5))

- **core**: Keep the excluded static-route scope's capability bookkeeping
  ([`78ade3c`](https://github.com/marcinpsk/nso-adapter/commit/78ade3c97f3f2204798c1751f1198dc33cf3414b))

- **core**: Keep the terminal apply transaction whole and its lock order right
  ([`99fee50`](https://github.com/marcinpsk/nso-adapter/commit/99fee50cd7ee510da379f9dc5b5d0392fea8aa6b))

- **core**: Make the claim cutoff strictly clear the lifecycle, and sharpen three proofs
  ([`725148e`](https://github.com/marcinpsk/nso-adapter/commit/725148ef4f98be4694c1254c1b053463c1dbd74d))

- **core**: Re-raise ClaimLostError through every broad catch on a claimed path
  ([`1385c30`](https://github.com/marcinpsk/nso-adapter/commit/1385c30fe843ca8ec88565e7231d4e991b415901))

- **core**: Resolve a cancellation delivered at the acquisition COMMIT
  ([`bc1262c`](https://github.com/marcinpsk/nso-adapter/commit/bc1262cd1bc9e4701a67475978afd0b7ecc3ace6))

- **core**: Roll back the guard before releasing; widen the failover bound; tolerate a vanished
  device
  ([`1310586`](https://github.com/marcinpsk/nso-adapter/commit/1310586469311fe3e9d05b27bb20261ce4b9d812))

- **db**: Validate the database URL before any migration work
  ([`856a223`](https://github.com/marcinpsk/nso-adapter/commit/856a223256d11ae831feb9acc4571570f966850b))

- **dev**: Restart adapter database with Docker
  ([`19d2725`](https://github.com/marcinpsk/nso-adapter/commit/19d2725b8030c74124f122cbb42de2ba60879af1))

- **devices**: Enforce device identity in the database and resolve onboard races
  ([`f0b0f87`](https://github.com/marcinpsk/nso-adapter/commit/f0b0f8720863a76734582a6c850ae40addd42be3))

- **static-route**: Scope the per-route error to the verdict this apply produced
  ([`c10d77e`](https://github.com/marcinpsk/nso-adapter/commit/c10d77eeb85276e47a66fe619e1419619a26a253))

- **store**: Bind aware-UTC instants everywhere and run tests on per-test PostgreSQL clones
  ([`62630e7`](https://github.com/marcinpsk/nso-adapter/commit/62630e78b6652a9adf744756d0b1198ed1b6766f))

- **store**: Normalize timestamps to timestamptz and one wire serializer
  ([`4aefeb4`](https://github.com/marcinpsk/nso-adapter/commit/4aefeb4de4dbcef88a63825e4244283be9dba278))

### Chores

- **ci**: Add dependabot for uv, actions, docker and compose
  ([`4916881`](https://github.com/marcinpsk/nso-adapter/commit/491688175b3e21bdfe0974f496076625e3fbd3b1))

- **db**: PostgreSQL is the only engine — reject other URLs at startup
  ([`a39a4b0`](https://github.com/marcinpsk/nso-adapter/commit/a39a4b0904caf49c7c6107c893de2c65b9a95700))

### Continuous Integration

- Enable the PostgreSQL-only test job
  ([`6d88f40`](https://github.com/marcinpsk/nso-adapter/commit/6d88f40939c209da1858a7125448a8497a6fd4e8))

- Probe the TCP listener, not the init-time socket server
  ([`746125b`](https://github.com/marcinpsk/nso-adapter/commit/746125b7fd6d29a1e354c2cdd3ea5114cd11dccb))

- **release**: Publish from conventional commits
  ([`9fd5a98`](https://github.com/marcinpsk/nso-adapter/commit/9fd5a982400cc13033a18395977f86628f80c627))

- **release**: Release-please to GHCR with semver tags on merge to main
  ([`2118393`](https://github.com/marcinpsk/nso-adapter/commit/21183934b7ae4c6192f9b5af0d68367f5c5f3b92))

### Documentation

- **api**: Describe what the static-route replacement path actually ships
  ([`3c7cf6a`](https://github.com/marcinpsk/nso-adapter/commit/3c7cf6a7ed8e66825b294b33096f1497ca98bbde))

- **api-contract**: Document the static-route settlement carriage
  ([`470faa4`](https://github.com/marcinpsk/nso-adapter/commit/470faa49da1809c2d32100ea46dbae71ee9bdf0a))

- **config**: Document the intent claim wait knob
  ([`98aea34`](https://github.com/marcinpsk/nso-adapter/commit/98aea34dad65acf023f2e1a38e4076bd6073c2d4))

### Features

- **api**: Claim the device before reading the plan it mutates
  ([`f59fa25`](https://github.com/marcinpsk/nso-adapter/commit/f59fa254b26fba3542fcc5170178f314195ccf0d))

- **api**: Fold the static-route removal job into the endpoint transaction
  ([`9ffa908`](https://github.com/marcinpsk/nso-adapter/commit/9ffa908fc5571cd312803209fc29916add2487d5))

- **api**: Route_id-first static-route matching, payload refusals, rollout fence
  ([`1fcaedd`](https://github.com/marcinpsk/nso-adapter/commit/1fcaedd87a3a5a3098ba22602b317b15ee0e273b))

- **core**: Acquire the device claim for the failover tick
  ([`a03daf1`](https://github.com/marcinpsk/nso-adapter/commit/a03daf145f06c0bffb462d9ef434c3ba8e5db21f))

- **core**: Add the static-route replacement classifier and clear carrier
  ([`dc3c88b`](https://github.com/marcinpsk/nso-adapter/commit/dc3c88bf239a2f05b40d247e7d2723748352ad29))

- **core**: Admit one provision per node at the database
  ([`f49f277`](https://github.com/marcinpsk/nso-adapter/commit/f49f27779108e5191d225275a696211ca43d3261))

- **core**: Atomic, handoff-safe job admission
  ([`9130e6b`](https://github.com/marcinpsk/nso-adapter/commit/9130e6b24030bdf19f04d7bac121ba76b1f904c7))

- **core**: Claim guard, three-state commit outcome, staleness reaper
  ([`80bc463`](https://github.com/marcinpsk/nso-adapter/commit/80bc4630807d3cc88d83e57e0aa2130528f00ce1))

- **core**: Claim-first worker — acquire the device, then its exact queued head
  ([`d3c06a1`](https://github.com/marcinpsk/nso-adapter/commit/d3c06a1a5306e9f454a5bdd45d7153f685213e7b))

- **core**: Deliver a static-route replacement with a guarded PUT
  ([`82db7e9`](https://github.com/marcinpsk/nso-adapter/commit/82db7e96f10f44e2147f237dd24e62cd60b07ec3))

- **core**: Deliver the static-route replacement an atomic apply cannot stage
  ([`f8b41e3`](https://github.com/marcinpsk/nso-adapter/commit/f8b41e389e9a161d5272f1bf9362743cbf19ebee))

- **core**: Hold the device claim across provision's post-map phase
  ([`f935e76`](https://github.com/marcinpsk/nso-adapter/commit/f935e76e4bc9a96d38252608cbae0a26d9392d0d))

- **core**: Prove a static-route apply before recording what it deployed
  ([`f4eefe3`](https://github.com/marcinpsk/nso-adapter/commit/f4eefe3144181bd043963bebc54e7193e126c275))

- **core**: Retract static routes against the live service and prove it
  ([`67fbbc2`](https://github.com/marcinpsk/nso-adapter/commit/67fbbc249107bd5fcf3749cb2d8a1ba5a28b18ba))

- **core**: Single recovery clock — retire the legacy job-status reaper
  ([`aba5a77`](https://github.com/marcinpsk/nso-adapter/commit/aba5a77ae5729f20e5ea3f7edcfd3c3d20b3be61))

- **core**: Split the active-job lookup three ways and narrow dedupe to queued same-type
  ([`9ec5367`](https://github.com/marcinpsk/nso-adapter/commit/9ec5367ee98063a409046605b2c38a02a2d62afb))

- **core**: Sweep uncarried tombstones into removal jobs
  ([`6de8370`](https://github.com/marcinpsk/nso-adapter/commit/6de8370afb33c90dd7d47a6b87983c17967241f8))

- **core**: Tear a device down under its claim, intent roots before jobs
  ([`4535e4b`](https://github.com/marcinpsk/nso-adapter/commit/4535e4b36ae2274fbb0c5534e77c0024716273fc))

- **core**: Two-phase worker cancellation, bounded drain, fail-stop
  ([`e33e9c4`](https://github.com/marcinpsk/nso-adapter/commit/e33e9c4994be3ba6dd96b2220ef2b1fe37f687bf))

- **static-route**: Carry the intent generation, echo the settlement triple, report per-route errors
  ([`10137be`](https://github.com/marcinpsk/nso-adapter/commit/10137be398b70d3bde03e0bd0caa6af302463379))

- **store**: Static-route route_id, deployed_key and deletion tombstones
  ([`1e245aa`](https://github.com/marcinpsk/nso-adapter/commit/1e245aae562db088b51db1ac64b8d68bd01d0f35))

- **store**: The exclusive per-device execution claim table
  ([`1ad71ec`](https://github.com/marcinpsk/nso-adapter/commit/1ad71ec52adb9d2b1dac736333522aa9d69ebdb5))

### Performance Improvements

- **test**: Parallelize local pytest runs
  ([`611a3cd`](https://github.com/marcinpsk/nso-adapter/commit/611a3cd642f8453ea61c3980543ee352274dfccf))

### Testing

- **core**: Pin the lock order, the endpoint/worker handoff and Path A
  ([`3ef76de`](https://github.com/marcinpsk/nso-adapter/commit/3ef76de628a2d6ffb83a3cc73a4d687c197fab93))

- **db**: Add PG clone fixtures and a deterministic session helper
  ([`d19ac81`](https://github.com/marcinpsk/nso-adapter/commit/d19ac8125ecb6a6006f64867d27651edcc0da691))

- **db**: Declare the throwaway PostgreSQL test server
  ([`69a6e02`](https://github.com/marcinpsk/nso-adapter/commit/69a6e027dbb1ccdb3a884bce9a66de76c550deb9))

- **db**: Make the read-snapshot unconditional and retire the sqlite read lane
  ([`fcd5e14`](https://github.com/marcinpsk/nso-adapter/commit/fcd5e143b4f9f2edcbbffda298833838515bc1d1))

- **db**: Retire the write-path sqlite branches and pin the caller-session contract
  ([`a739f39`](https://github.com/marcinpsk/nso-adapter/commit/a739f39e9b4d5ebf98e582c82882c449434bda78))

- **store**: Pin migration revisions and strengthen R1a assertions
  ([`49013ac`](https://github.com/marcinpsk/nso-adapter/commit/49013acfe77234cfa1bf3a92a48e4d6d4f5022d0))


## v0.1.0 (2026-07-27)

- Initial Release
