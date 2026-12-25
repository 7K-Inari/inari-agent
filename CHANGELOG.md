# Changelog

## [0.8.0](https://github.com/7K-Inari/inari-agent/compare/v0.7.2...v0.8.0) (2026-12-24)


### ⚠ BREAKING CHANGES

* **status:** agents no longer watch or report the legacy <Kind>.platform.inari.io kinds by default; status for platform resources flows from the rendered kinds.
* migrate to connect-go v2 ([#80](https://github.com/7K-Inari/inari-agent/issues/80))

### Features

* agent lifecycle interfaces (Registrar, StreamClient, CapabilityWatcher, CommandHandler) ([7707c90](https://github.com/7K-Inari/inari-agent/commit/7707c90442de4822f9ed580f80dfc0fcb35be1da))
* **agent:** baseline repo binding + first-class addon discovery/registration (Features A+C) ([#83](https://github.com/7K-Inari/inari-agent/issues/83)) ([50f4822](https://github.com/7K-Inari/inari-agent/commit/50f48227cca3e64915492ac66ddf86e16ab4dd56))
* **agent:** stream-aware /readyz with disconnect grace period ([6f39b42](https://github.com/7K-Inari/inari-agent/commit/6f39b422daa3036792dccb48826b566f486a0d62))
* **argocd:** bundle/BYO lifecycle with skew policy, Application/AppProject management, register handler ([d0ef32e](https://github.com/7K-Inari/inari-agent/commit/d0ef32eb55b7cae52ed0ff1f975977b298229a05))
* **argocd:** invoke-action handler tunneling sync/refresh/rollback ([13d536c](https://github.com/7K-Inari/inari-agent/commit/13d536c7a836b824f967228918488d81cf78412c))
* **capability:** discovery watchers + brownfield classification ([fd27417](https://github.com/7K-Inari/inari-agent/commit/fd274175c4e418ffdb21ff58dbe5a01304a9acab))
* **chart:** add discovery.name and namespaceCreate knobs for shared-cluster installs ([#88](https://github.com/7K-Inari/inari-agent/issues/88)) ([88519fd](https://github.com/7K-Inari/inari-agent/commit/88519fd0268789b74b3b4cd1a374cb1829ffdfa7))
* **chart:** add opt-in OIDC client ExternalSecret template ([#23](https://github.com/7K-Inari/inari-agent/issues/23)) ([8dce008](https://github.com/7K-Inari/inari-agent/commit/8dce008a29e60405e6e322791361de0999260ed7))
* **chart:** HA active-passive posture (leader election, PDB, spread) ([1c21fa7](https://github.com/7K-Inari/inari-agent/commit/1c21fa74cd97241297a3103b397de9efe326d987))
* **ci:** publish the agent chart as an edge OCI artifact per main merge ([#89](https://github.com/7K-Inari/inari-agent/issues/89)) ([53f8ba4](https://github.com/7K-Inari/inari-agent/commit/53f8ba49a97ac6e241779709bef8180519088a4f))
* **cmd:** wire registrar/stream/watchers/dispatcher lifecycle ([d53a1fa](https://github.com/7K-Inari/inari-agent/commit/d53a1fad4aed11da1fbae1df885c5f5c98c352ea))
* **command:** idempotent command handler skeletons ([b7dc4f5](https://github.com/7K-Inari/inari-agent/commit/b7dc4f5fd155709c7b4ea0782a25b8f2882eeb5e))
* **command:** per-kind handler registry, durable journal, git-backed render/apply handlers ([5fd162e](https://github.com/7K-Inari/inari-agent/commit/5fd162e0bf5225287bacaf81508e67148cf3a8af))
* **command:** W2 agent credential redemption and per-command ArgoCD bearer ([#37](https://github.com/7K-Inari/inari-agent/issues/37)) ([20684b7](https://github.com/7K-Inari/inari-agent/commit/20684b7d707431c33585865a94b7373c8bddc1db))
* deliver ESO SecretStores to the tenant state repo ([#17](https://github.com/7K-Inari/inari-agent/issues/17)) ([80f6272](https://github.com/7K-Inari/inari-agent/commit/80f627269024d8fa3e3ed420203ed4d7ad961495))
* deploy manifests and Helm chart with minimal RBAC ([eefa88f](https://github.com/7K-Inari/inari-agent/commit/eefa88f421d568ec8139580921d87cb065506b65))
* **git:** provider abstraction with GitHub App auth via ESO credentials ([18a5fbb](https://github.com/7K-Inari/inari-agent/commit/18a5fbb4bc95d07f47fc996cdfaf5b2c73801795))
* HA active-passive posture (leader election, PDB, stream-aware readiness) ([ea8c068](https://github.com/7K-Inari/inari-agent/commit/ea8c0684d5dd3b055cb485be8a7109dde56737c4))
* inari-agent M0 scaffolding — manager, interfaces, deploy artifacts, CI ([bf4bb27](https://github.com/7K-Inari/inari-agent/commit/bf4bb2702b5cf0b40330e1a81df678c0da22c379))
* M1 agent connect — registrar, event stream, capability watchers, release pipeline ([1fc043a](https://github.com/7K-Inari/inari-agent/commit/1fc043a904efe889cafb39f95e1737c453186ae9))
* M2 command handlers — git renderer, ArgoCD integration, status streamer, invoke-action ([256d954](https://github.com/7K-Inari/inari-agent/commit/256d95414bbd70dd4f716ea3a816afa26c81da85))
* migrate to connect-go v2 ([#80](https://github.com/7K-Inari/inari-agent/issues/80)) ([e0a246b](https://github.com/7K-Inari/inari-agent/commit/e0a246b7a790168a3ab3a11619d9db08040fec0b))
* no-op reconcile loop and manager wiring ([afaf3e9](https://github.com/7K-Inari/inari-agent/commit/afaf3e98110e038ba218be8be9d6206130cdb744))
* **registration:** bootstrap token exchange + ESO secret resolution ([a7d03a1](https://github.com/7K-Inari/inari-agent/commit/a7d03a1d8802d466c1c9bff6bf3fb99ae281acd6))
* **release:** per-merge edge releases (vX.Y.Z-&lt;sha&gt; + moving edge channel) ([#38](https://github.com/7K-Inari/inari-agent/issues/38)) ([aa70d82](https://github.com/7K-Inari/inari-agent/commit/aa70d82086a423c6ea0fdb418e23c6a16bb0bc68))
* **render:** KRO RGD instance renderer and OCI/git bundle fetcher ([10e50f1](https://github.com/7K-Inari/inari-agent/commit/10e50f1ffb8fc81e7c6300f90da34fa9b955638c))
* report labeled verification workflows ([06b3b8b](https://github.com/7K-Inari/inari-agent/commit/06b3b8bf676751bab577c2b846b158cda23c44a3))
* **status:** configurable GVR/label status watches for native platform resources ([#84](https://github.com/7K-Inari/inari-agent/issues/84)) ([37f92d0](https://github.com/7K-Inari/inari-agent/commit/37f92d0bf4ab6394c6c23d6be230bfd613be5815))
* **status:** drop the legacy platform.inari.io watches for the server-rendered kinds (operator sunset Phase 4) ([#86](https://github.com/7K-Inari/inari-agent/issues/86)) ([f33a462](https://github.com/7K-Inari/inari-agent/commit/f33a462834f0acb8c1e5d851ff4e2ecb7a891f59))
* **status:** status streamer plus lifecycle wiring, RBAC, and env config ([5d89336](https://github.com/7K-Inari/inari-agent/commit/5d893365e758fbc8b0f40263a5e761995a2c2d16))
* **status:** stream platform.inari.io CRD conditions as status updates ([#16](https://github.com/7K-Inari/inari-agent/issues/16)) ([1b85746](https://github.com/7K-Inari/inari-agent/commit/1b857468f8862d8b6e07326c9723403896f479f4))
* **stream:** EventStream client with JWT auth, keepalive, backoff, resync ([0c09463](https://github.com/7K-Inari/inari-agent/commit/0c094630af9958a3c3004a07afe41d9abae4e968))
* **tunnelagent:** in-cluster kubectl tunnel relay binary + chart (plan §8) ([#49](https://github.com/7K-Inari/inari-agent/issues/49)) ([99217e7](https://github.com/7K-Inari/inari-agent/commit/99217e7de3dcbe318213cda754c4520c6fd57b00))
* **tunnelagent:** migrate to inari.tunnel.v2 multi-valued headers ([c2ac227](https://github.com/7K-Inari/inari-agent/commit/c2ac2271b5e6672bfb56d5c15e2695ecbb1eba31))
* **tunnelagent:** migrate to inari.tunnel.v2 multi-valued headers ([c5ba7ca](https://github.com/7K-Inari/inari-agent/commit/c5ba7ca8077182950ac2447b5d5a69a83b3603f4))
* **verification:** report labeled workflows over agent stream ([52d56c8](https://github.com/7K-Inari/inari-agent/commit/52d56c8d34ada2565a26c1acc96ce0c39d586d83))


### Bug Fixes

* address M2 review findings in streamer, journal, invoke-action, OpenPR ([8be3587](https://github.com/7K-Inari/inari-agent/commit/8be3587e2f3a781f707f74d2d79deecbc4b748c5))
* **agent:** grant events RBAC for leader-election recording ([7bce302](https://github.com/7K-Inari/inari-agent/commit/7bce30204b9d1040a1a69870362e1660d51ca424))
* **agent:** grant events RBAC for leader-election recording ([b23a862](https://github.com/7K-Inari/inari-agent/commit/b23a8625d469c86306a9cfa44783fe71f4e02cd5))
* **agent:** NACK transient command failures with command_id, not event id ([#31](https://github.com/7K-Inari/inari-agent/issues/31)) ([cdb0c04](https://github.com/7K-Inari/inari-agent/commit/cdb0c041cd7000221837d28e909c6f34dd29fd0e))
* **agent:** persist registration ConfigMap in the pod's own namespace ([#90](https://github.com/7K-Inari/inari-agent/issues/90)) ([0e1e545](https://github.com/7K-Inari/inari-agent/commit/0e1e54528b4e017b38cd7fb3080e6cd9341e8d1b))
* **agent:** remove obsolete registration reset ([#103](https://github.com/7K-Inari/inari-agent/issues/103)) ([1f570bd](https://github.com/7K-Inari/inari-agent/commit/1f570bd913852bba27eae21f1f251b1ab9a2e213))
* **agent:** stable stream lifecycle, app error surfacing, Applications RBAC ([#33](https://github.com/7K-Inari/inari-agent/issues/33)) ([6ae78f3](https://github.com/7K-Inari/inari-agent/commit/6ae78f3fc6053c00add15054b1689ef81bfada5b))
* **chart,agent:** guard HA misconfigurations (active-active, PDB deadlock, negative grace) ([0f23f8a](https://github.com/7K-Inari/inari-agent/commit/0f23f8a88508e3d8ba7ec781c5fd3aca606ea78f))
* **chart:** grant configmaps access in agent Role (command journal, registration credentials) ([#25](https://github.com/7K-Inari/inari-agent/issues/25)) ([719a9ff](https://github.com/7K-Inari/inari-agent/commit/719a9ff09d02e126bd4fb6bfbad7e26444614224))
* **chart:** raise agent memory budget to 512Mi (measured OOM headroom) ([#91](https://github.com/7K-Inari/inari-agent/issues/91)) ([c74e714](https://github.com/7K-Inari/inari-agent/commit/c74e7140f2b5d423b300f55dabbe860fe18405e0))
* **ci:** drop unused type, make fake stream connect deterministically, await secret wiring ([5781f70](https://github.com/7K-Inari/inari-agent/commit/5781f702be8e9d27a3bcbba2822287add5d35277))
* **ci:** restore the verify job in the release workflow ([488e55e](https://github.com/7K-Inari/inari-agent/commit/488e55ef1de072117d11c3012e97483c8a3114e5))
* **ci:** restore the verify job in the release workflow ([73fc0df](https://github.com/7K-Inari/inari-agent/commit/73fc0df393deddbc9f00ea4d40b2c0e0b7361012))
* **ci:** strip binary debug info for image budget; fix lint findings ([20d7f58](https://github.com/7K-Inari/inari-agent/commit/20d7f58a2b74c61360c23546f059dee9a9c58690))
* **cmd:** scope Helm discovery to INARI_HELM_NAMESPACES (least privilege) ([4f6e7cb](https://github.com/7K-Inari/inari-agent/commit/4f6e7cbb2fca9d967f61454a274b5f400d2e06b6))
* **deps:** pin inari-api v0.9.0 ([#110](https://github.com/7K-Inari/inari-agent/issues/110)) ([707a32d](https://github.com/7K-Inari/inari-agent/commit/707a32d8010f9143e19c3d6c8b6a72d63dfe5cc9))
* **git:** prevent credential leaks on redirects ([c8037ff](https://github.com/7K-Inari/inari-agent/commit/c8037ffa09ef6d645cbac94c2bad29b109b8c0b9))
* **git:** prevent credential leaks on redirects ([9295d19](https://github.com/7K-Inari/inari-agent/commit/9295d19a8342edefa8fd9737f368ea3955d95906))
* make CI lint and footprint guard actually work ([80bb9ce](https://github.com/7K-Inari/inari-agent/commit/80bb9ce24f812c98b1cc5b48f95edddfe71e5718))
* qa findings — fail-closed gate wiring, ignore exclusion, command backpressure, token caching, backoff jitter ([d11867e](https://github.com/7K-Inari/inari-agent/commit/d11867e96bf405314399c0df33e845c7a332b201))
* **release:** add provenance-only repair path ([227c292](https://github.com/7K-Inari/inari-agent/commit/227c2928437cb1959e99e55f01f75f6b4658a027))
* **release:** compile SHA-pinned SLSA generator ([528c94c](https://github.com/7K-Inari/inari-agent/commit/528c94ca054b7c5f75a7548c27b11e69e3120f7d))
* **release:** correct setup-helm action and allow private-repo SLSA provenance ([cd46741](https://github.com/7K-Inari/inari-agent/commit/cd46741a4ad6aff13169e0d917be04cf8a97d7ba))
* **release:** expand IMAGE via env context in sbom-action input ([#18](https://github.com/7K-Inari/inari-agent/issues/18)) ([74de61b](https://github.com/7K-Inari/inari-agent/commit/74de61b1ada56d677d5b7aa1f877a14a4375d927))
* **release:** pass ghcr registry credentials to SLSA provenance generator ([b320b3b](https://github.com/7K-Inari/inari-agent/commit/b320b3b206a1217c1c1f44c30a0f1e0478687595))
* **release:** repair SHA-pinned SLSA provenance ([97480c5](https://github.com/7K-Inari/inari-agent/commit/97480c5da023709271f4757e94102d17918b2c45))
* **release:** resolve env-context and module-path bugs in release pipeline ([d38ee31](https://github.com/7K-Inari/inari-agent/commit/d38ee31da96c618003af6cd276e34f9bf3e71a24))
* **release:** write multiline image tags output with heredoc delimiter ([0169462](https://github.com/7K-Inari/inari-agent/commit/016946218be782f55b89f133c66b7be2047e47a4))
* **release:** write multiline image tags output with heredoc delimiter ([57d3748](https://github.com/7K-Inari/inari-agent/commit/57d374856479f16dbe54b4204c80527670e669ee))
* **stream:** keep control-plane stream long-lived ([#28](https://github.com/7K-Inari/inari-agent/issues/28)) ([#32](https://github.com/7K-Inari/inari-agent/issues/32)) ([9bff3e8](https://github.com/7K-Inari/inari-agent/commit/9bff3e866260931d729803e36f4e96128bc4e89c))
* survive restarts after registration; log stream session errors ([bef4b1c](https://github.com/7K-Inari/inari-agent/commit/bef4b1c1765d09bcb0809688899e593d53aa7ac8))
* survive restarts after registration; log stream session errors ([cc77255](https://github.com/7K-Inari/inari-agent/commit/cc77255e800513299ed9cb54c59e2ff966bf1b08))
* **tunnelagent:** canonicalize inbound header keys in applyHeaders (qa) ([d619522](https://github.com/7K-Inari/inari-agent/commit/d6195227bb142c91aa5a0c6a197e88ccb1bdfc9e))
* **tunnelagent:** copy outbound frame bytes before queueing (N3c port-forward corruption) ([#59](https://github.com/7K-Inari/inari-agent/issues/59)) ([b2d3a41](https://github.com/7K-Inari/inari-agent/commit/b2d3a41b0d1c1fcf3ac6b70b6eea1eccb308a69f))
* **tunnelagent:** force fresh token on session rotation (stop access-info flap) ([76beeec](https://github.com/7K-Inari/inari-agent/commit/76beeecee5ce55f891b02063771e26d5043e37d8))
* **tunnelagent:** force fresh token on session rotation (stop access-info flap) ([8183635](https://github.com/7K-Inari/inari-agent/commit/818363584f2331312daa0fe2ee92e0431d2d5a7e))
* **tunnelagent:** re-add Connection: Upgrade on upgrade requests (review) ([af5a41f](https://github.com/7K-Inari/inari-agent/commit/af5a41f089fbd07ee89335b512081f0260dc871b))
* validate file paths against path traversal; test OpenPR ([2f8676a](https://github.com/7K-Inari/inari-agent/commit/2f8676a1e0ba7a0d16443160173332cae6b4d230))
* **verification:** ignore observation time in reconnect report hashing ([2052c39](https://github.com/7K-Inari/inari-agent/commit/2052c39397138b4dff45bf710f63a51c11fc6b8a))
* **verification:** satisfy agent lint checks ([acbed1d](https://github.com/7K-Inari/inari-agent/commit/acbed1d27501ff8ca39c84d7c166138bc51e313e))


### Performance Improvements

* **capability:** metadata-only informers and discovery skip for absent APIs ([#14](https://github.com/7K-Inari/inari-agent/issues/14)) ([e319428](https://github.com/7K-Inari/inari-agent/commit/e3194281246e007150967b5238ec10068f4db52b))

## [0.7.2](https://github.com/7K-Inari/inari-agent/compare/v0.7.1...v0.7.2) (2026-12-23)


### Bug Fixes

* **agent:** remove obsolete registration reset ([#103](https://github.com/7K-Inari/inari-agent/issues/103)) ([1f570bd](https://github.com/7K-Inari/inari-agent/commit/1f570bd913852bba27eae21f1f251b1ab9a2e213))
* **deps:** pin inari-api v0.9.0 ([#110](https://github.com/7K-Inari/inari-agent/issues/110)) ([707a32d](https://github.com/7K-Inari/inari-agent/commit/707a32d8010f9143e19c3d6c8b6a72d63dfe5cc9))

## [0.7.1](https://github.com/7K-Inari/inari-agent/compare/v0.7.0...v0.7.1) (2026-12-10)


### Bug Fixes

* **release:** add provenance-only repair path ([227c292](https://github.com/7K-Inari/inari-agent/commit/227c2928437cb1959e99e55f01f75f6b4658a027))
* **release:** compile SHA-pinned SLSA generator ([528c94c](https://github.com/7K-Inari/inari-agent/commit/528c94ca054b7c5f75a7548c27b11e69e3120f7d))
* **release:** repair SHA-pinned SLSA provenance ([97480c5](https://github.com/7K-Inari/inari-agent/commit/97480c5da023709271f4757e94102d17918b2c45))

## [0.7.0](https://github.com/7K-Inari/inari-agent/compare/v0.6.0...v0.7.0) (2026-11-25)


### Features

* report labeled verification workflows ([06b3b8b](https://github.com/7K-Inari/inari-agent/commit/06b3b8bf676751bab577c2b846b158cda23c44a3))
* **verification:** report labeled workflows over agent stream ([52d56c8](https://github.com/7K-Inari/inari-agent/commit/52d56c8d34ada2565a26c1acc96ce0c39d586d83))


### Bug Fixes

* **git:** prevent credential leaks on redirects ([c8037ff](https://github.com/7K-Inari/inari-agent/commit/c8037ffa09ef6d645cbac94c2bad29b109b8c0b9))
* **git:** prevent credential leaks on redirects ([9295d19](https://github.com/7K-Inari/inari-agent/commit/9295d19a8342edefa8fd9737f368ea3955d95906))
* **verification:** ignore observation time in reconnect report hashing ([2052c39](https://github.com/7K-Inari/inari-agent/commit/2052c39397138b4dff45bf710f63a51c11fc6b8a))
* **verification:** satisfy agent lint checks ([acbed1d](https://github.com/7K-Inari/inari-agent/commit/acbed1d27501ff8ca39c84d7c166138bc51e313e))

## [0.6.0](https://github.com/7K-Inari/inari-agent/compare/v0.5.1...v0.6.0) (2026-11-14)


### ⚠ BREAKING CHANGES

* **status:** agents no longer watch or report the legacy <Kind>.platform.inari.io kinds by default; status for platform resources flows from the rendered kinds.
* migrate to connect-go v2 ([#80](https://github.com/7K-Inari/inari-agent/issues/80))

### Features

* **agent:** baseline repo binding + first-class addon discovery/registration (Features A+C) ([#83](https://github.com/7K-Inari/inari-agent/issues/83)) ([50f4822](https://github.com/7K-Inari/inari-agent/commit/50f48227cca3e64915492ac66ddf86e16ab4dd56))
* **agent:** stream-aware /readyz with disconnect grace period ([6f39b42](https://github.com/7K-Inari/inari-agent/commit/6f39b422daa3036792dccb48826b566f486a0d62))
* **chart:** add discovery.name and namespaceCreate knobs for shared-cluster installs ([#88](https://github.com/7K-Inari/inari-agent/issues/88)) ([88519fd](https://github.com/7K-Inari/inari-agent/commit/88519fd0268789b74b3b4cd1a374cb1829ffdfa7))
* **chart:** HA active-passive posture (leader election, PDB, spread) ([1c21fa7](https://github.com/7K-Inari/inari-agent/commit/1c21fa74cd97241297a3103b397de9efe326d987))
* **ci:** publish the agent chart as an edge OCI artifact per main merge ([#89](https://github.com/7K-Inari/inari-agent/issues/89)) ([53f8ba4](https://github.com/7K-Inari/inari-agent/commit/53f8ba49a97ac6e241779709bef8180519088a4f))
* **command:** W2 agent credential redemption and per-command ArgoCD bearer ([#37](https://github.com/7K-Inari/inari-agent/issues/37)) ([20684b7](https://github.com/7K-Inari/inari-agent/commit/20684b7d707431c33585865a94b7373c8bddc1db))
* HA active-passive posture (leader election, PDB, stream-aware readiness) ([ea8c068](https://github.com/7K-Inari/inari-agent/commit/ea8c0684d5dd3b055cb485be8a7109dde56737c4))
* migrate to connect-go v2 ([#80](https://github.com/7K-Inari/inari-agent/issues/80)) ([e0a246b](https://github.com/7K-Inari/inari-agent/commit/e0a246b7a790168a3ab3a11619d9db08040fec0b))
* **release:** per-merge edge releases (vX.Y.Z-&lt;sha&gt; + moving edge channel) ([#38](https://github.com/7K-Inari/inari-agent/issues/38)) ([aa70d82](https://github.com/7K-Inari/inari-agent/commit/aa70d82086a423c6ea0fdb418e23c6a16bb0bc68))
* **status:** configurable GVR/label status watches for native platform resources ([#84](https://github.com/7K-Inari/inari-agent/issues/84)) ([37f92d0](https://github.com/7K-Inari/inari-agent/commit/37f92d0bf4ab6394c6c23d6be230bfd613be5815))
* **status:** drop the legacy platform.inari.io watches for the server-rendered kinds (operator sunset Phase 4) ([#86](https://github.com/7K-Inari/inari-agent/issues/86)) ([f33a462](https://github.com/7K-Inari/inari-agent/commit/f33a462834f0acb8c1e5d851ff4e2ecb7a891f59))
* **tunnelagent:** in-cluster kubectl tunnel relay binary + chart (plan §8) ([#49](https://github.com/7K-Inari/inari-agent/issues/49)) ([99217e7](https://github.com/7K-Inari/inari-agent/commit/99217e7de3dcbe318213cda754c4520c6fd57b00))
* **tunnelagent:** migrate to inari.tunnel.v2 multi-valued headers ([c2ac227](https://github.com/7K-Inari/inari-agent/commit/c2ac2271b5e6672bfb56d5c15e2695ecbb1eba31))
* **tunnelagent:** migrate to inari.tunnel.v2 multi-valued headers ([c5ba7ca](https://github.com/7K-Inari/inari-agent/commit/c5ba7ca8077182950ac2447b5d5a69a83b3603f4))


### Bug Fixes

* **agent:** grant events RBAC for leader-election recording ([7bce302](https://github.com/7K-Inari/inari-agent/commit/7bce30204b9d1040a1a69870362e1660d51ca424))
* **agent:** grant events RBAC for leader-election recording ([b23a862](https://github.com/7K-Inari/inari-agent/commit/b23a8625d469c86306a9cfa44783fe71f4e02cd5))
* **agent:** persist registration ConfigMap in the pod's own namespace ([#90](https://github.com/7K-Inari/inari-agent/issues/90)) ([0e1e545](https://github.com/7K-Inari/inari-agent/commit/0e1e54528b4e017b38cd7fb3080e6cd9341e8d1b))
* **chart,agent:** guard HA misconfigurations (active-active, PDB deadlock, negative grace) ([0f23f8a](https://github.com/7K-Inari/inari-agent/commit/0f23f8a88508e3d8ba7ec781c5fd3aca606ea78f))
* **chart:** raise agent memory budget to 512Mi (measured OOM headroom) ([#91](https://github.com/7K-Inari/inari-agent/issues/91)) ([c74e714](https://github.com/7K-Inari/inari-agent/commit/c74e7140f2b5d423b300f55dabbe860fe18405e0))
* **tunnelagent:** canonicalize inbound header keys in applyHeaders (qa) ([d619522](https://github.com/7K-Inari/inari-agent/commit/d6195227bb142c91aa5a0c6a197e88ccb1bdfc9e))
* **tunnelagent:** copy outbound frame bytes before queueing (N3c port-forward corruption) ([#59](https://github.com/7K-Inari/inari-agent/issues/59)) ([b2d3a41](https://github.com/7K-Inari/inari-agent/commit/b2d3a41b0d1c1fcf3ac6b70b6eea1eccb308a69f))
* **tunnelagent:** force fresh token on session rotation (stop access-info flap) ([76beeec](https://github.com/7K-Inari/inari-agent/commit/76beeecee5ce55f891b02063771e26d5043e37d8))
* **tunnelagent:** force fresh token on session rotation (stop access-info flap) ([8183635](https://github.com/7K-Inari/inari-agent/commit/818363584f2331312daa0fe2ee92e0431d2d5a7e))
* **tunnelagent:** re-add Connection: Upgrade on upgrade requests (review) ([af5a41f](https://github.com/7K-Inari/inari-agent/commit/af5a41f089fbd07ee89335b512081f0260dc871b))

## [0.5.1](https://github.com/7K-Inari/inari-agent/compare/v0.5.0...v0.5.1) (2026-09-24)


### Bug Fixes

* **agent:** NACK transient command failures with command_id, not event id ([#31](https://github.com/7K-Inari/inari-agent/issues/31)) ([cdb0c04](https://github.com/7K-Inari/inari-agent/commit/cdb0c041cd7000221837d28e909c6f34dd29fd0e))
* **agent:** stable stream lifecycle, app error surfacing, Applications RBAC ([#33](https://github.com/7K-Inari/inari-agent/issues/33)) ([6ae78f3](https://github.com/7K-Inari/inari-agent/commit/6ae78f3fc6053c00add15054b1689ef81bfada5b))
* **chart:** grant configmaps access in agent Role (command journal, registration credentials) ([#25](https://github.com/7K-Inari/inari-agent/issues/25)) ([719a9ff](https://github.com/7K-Inari/inari-agent/commit/719a9ff09d02e126bd4fb6bfbad7e26444614224))
* **stream:** keep control-plane stream long-lived ([#28](https://github.com/7K-Inari/inari-agent/issues/28)) ([#32](https://github.com/7K-Inari/inari-agent/issues/32)) ([9bff3e8](https://github.com/7K-Inari/inari-agent/commit/9bff3e866260931d729803e36f4e96128bc4e89c))

## [0.5.0](https://github.com/7K-Inari/inari-agent/compare/v0.4.3...v0.5.0) (2026-09-18)


### Features

* **chart:** add opt-in OIDC client ExternalSecret template ([#23](https://github.com/7K-Inari/inari-agent/issues/23)) ([8dce008](https://github.com/7K-Inari/inari-agent/commit/8dce008a29e60405e6e322791361de0999260ed7))

## [0.4.3](https://github.com/7K-Inari/inari-agent/compare/v0.4.2...v0.4.3) (2026-09-15)


### Bug Fixes

* **release:** pass ghcr registry credentials to SLSA provenance generator ([b320b3b](https://github.com/7K-Inari/inari-agent/commit/b320b3b206a1217c1c1f44c30a0f1e0478687595))

## [0.4.2](https://github.com/7K-Inari/inari-agent/compare/v0.4.1...v0.4.2) (2026-09-15)


### Bug Fixes

* **release:** correct setup-helm action and allow private-repo SLSA provenance ([cd46741](https://github.com/7K-Inari/inari-agent/commit/cd46741a4ad6aff13169e0d917be04cf8a97d7ba))

## [0.4.1](https://github.com/7K-Inari/inari-agent/compare/v0.4.0...v0.4.1) (2026-09-15)


### Bug Fixes

* **release:** expand IMAGE via env context in sbom-action input ([#18](https://github.com/7K-Inari/inari-agent/issues/18)) ([74de61b](https://github.com/7K-Inari/inari-agent/commit/74de61b1ada56d677d5b7aa1f877a14a4375d927))

## [0.4.0](https://github.com/7K-Inari/inari-agent/compare/v0.3.0...v0.4.0) (2026-09-14)


### Features

* deliver ESO SecretStores to the tenant state repo ([#17](https://github.com/7K-Inari/inari-agent/issues/17)) ([80f6272](https://github.com/7K-Inari/inari-agent/commit/80f627269024d8fa3e3ed420203ed4d7ad961495))
* **status:** stream platform.inari.io CRD conditions as status updates ([#16](https://github.com/7K-Inari/inari-agent/issues/16)) ([1b85746](https://github.com/7K-Inari/inari-agent/commit/1b857468f8862d8b6e07326c9723403896f479f4))


### Performance Improvements

* **capability:** metadata-only informers and discovery skip for absent APIs ([#14](https://github.com/7K-Inari/inari-agent/issues/14)) ([e319428](https://github.com/7K-Inari/inari-agent/commit/e3194281246e007150967b5238ec10068f4db52b))

## [0.3.0](https://github.com/7K-Inari/inari-agent/compare/v0.2.0...v0.3.0) (2026-08-21)


### Features

* **argocd:** bundle/BYO lifecycle with skew policy, Application/AppProject management, register handler ([d0ef32e](https://github.com/7K-Inari/inari-agent/commit/d0ef32eb55b7cae52ed0ff1f975977b298229a05))
* **argocd:** invoke-action handler tunneling sync/refresh/rollback ([13d536c](https://github.com/7K-Inari/inari-agent/commit/13d536c7a836b824f967228918488d81cf78412c))
* **command:** per-kind handler registry, durable journal, git-backed render/apply handlers ([5fd162e](https://github.com/7K-Inari/inari-agent/commit/5fd162e0bf5225287bacaf81508e67148cf3a8af))
* **git:** provider abstraction with GitHub App auth via ESO credentials ([18a5fbb](https://github.com/7K-Inari/inari-agent/commit/18a5fbb4bc95d07f47fc996cdfaf5b2c73801795))
* M2 command handlers — git renderer, ArgoCD integration, status streamer, invoke-action ([256d954](https://github.com/7K-Inari/inari-agent/commit/256d95414bbd70dd4f716ea3a816afa26c81da85))
* **render:** KRO RGD instance renderer and OCI/git bundle fetcher ([10e50f1](https://github.com/7K-Inari/inari-agent/commit/10e50f1ffb8fc81e7c6300f90da34fa9b955638c))
* **status:** status streamer plus lifecycle wiring, RBAC, and env config ([5d89336](https://github.com/7K-Inari/inari-agent/commit/5d893365e758fbc8b0f40263a5e761995a2c2d16))


### Bug Fixes

* address M2 review findings in streamer, journal, invoke-action, OpenPR ([8be3587](https://github.com/7K-Inari/inari-agent/commit/8be3587e2f3a781f707f74d2d79deecbc4b748c5))
* **ci:** restore the verify job in the release workflow ([488e55e](https://github.com/7K-Inari/inari-agent/commit/488e55ef1de072117d11c3012e97483c8a3114e5))
* **ci:** restore the verify job in the release workflow ([73fc0df](https://github.com/7K-Inari/inari-agent/commit/73fc0df393deddbc9f00ea4d40b2c0e0b7361012))
* **ci:** strip binary debug info for image budget; fix lint findings ([20d7f58](https://github.com/7K-Inari/inari-agent/commit/20d7f58a2b74c61360c23546f059dee9a9c58690))
* **release:** write multiline image tags output with heredoc delimiter ([0169462](https://github.com/7K-Inari/inari-agent/commit/016946218be782f55b89f133c66b7be2047e47a4))
* **release:** write multiline image tags output with heredoc delimiter ([57d3748](https://github.com/7K-Inari/inari-agent/commit/57d374856479f16dbe54b4204c80527670e669ee))
* survive restarts after registration; log stream session errors ([bef4b1c](https://github.com/7K-Inari/inari-agent/commit/bef4b1c1765d09bcb0809688899e593d53aa7ac8))
* survive restarts after registration; log stream session errors ([cc77255](https://github.com/7K-Inari/inari-agent/commit/cc77255e800513299ed9cb54c59e2ff966bf1b08))
* validate file paths against path traversal; test OpenPR ([2f8676a](https://github.com/7K-Inari/inari-agent/commit/2f8676a1e0ba7a0d16443160173332cae6b4d230))

## [0.2.0](https://github.com/7K-Inari/inari-agent/compare/v0.1.0...v0.2.0) (2026-08-14)


### Features

* agent lifecycle interfaces (Registrar, StreamClient, CapabilityWatcher, CommandHandler) ([7707c90](https://github.com/7K-Inari/inari-agent/commit/7707c90442de4822f9ed580f80dfc0fcb35be1da))
* **capability:** discovery watchers + brownfield classification ([fd27417](https://github.com/7K-Inari/inari-agent/commit/fd274175c4e418ffdb21ff58dbe5a01304a9acab))
* **cmd:** wire registrar/stream/watchers/dispatcher lifecycle ([d53a1fa](https://github.com/7K-Inari/inari-agent/commit/d53a1fad4aed11da1fbae1df885c5f5c98c352ea))
* **command:** idempotent command handler skeletons ([b7dc4f5](https://github.com/7K-Inari/inari-agent/commit/b7dc4f5fd155709c7b4ea0782a25b8f2882eeb5e))
* deploy manifests and Helm chart with minimal RBAC ([eefa88f](https://github.com/7K-Inari/inari-agent/commit/eefa88f421d568ec8139580921d87cb065506b65))
* inari-agent M0 scaffolding — manager, interfaces, deploy artifacts, CI ([bf4bb27](https://github.com/7K-Inari/inari-agent/commit/bf4bb2702b5cf0b40330e1a81df678c0da22c379))
* M1 agent connect — registrar, event stream, capability watchers, release pipeline ([1fc043a](https://github.com/7K-Inari/inari-agent/commit/1fc043a904efe889cafb39f95e1737c453186ae9))
* no-op reconcile loop and manager wiring ([afaf3e9](https://github.com/7K-Inari/inari-agent/commit/afaf3e98110e038ba218be8be9d6206130cdb744))
* **registration:** bootstrap token exchange + ESO secret resolution ([a7d03a1](https://github.com/7K-Inari/inari-agent/commit/a7d03a1d8802d466c1c9bff6bf3fb99ae281acd6))
* **stream:** EventStream client with JWT auth, keepalive, backoff, resync ([0c09463](https://github.com/7K-Inari/inari-agent/commit/0c094630af9958a3c3004a07afe41d9abae4e968))


### Bug Fixes

* **ci:** drop unused type, make fake stream connect deterministically, await secret wiring ([5781f70](https://github.com/7K-Inari/inari-agent/commit/5781f702be8e9d27a3bcbba2822287add5d35277))
* **cmd:** scope Helm discovery to INARI_HELM_NAMESPACES (least privilege) ([4f6e7cb](https://github.com/7K-Inari/inari-agent/commit/4f6e7cbb2fca9d967f61454a274b5f400d2e06b6))
* make CI lint and footprint guard actually work ([80bb9ce](https://github.com/7K-Inari/inari-agent/commit/80bb9ce24f812c98b1cc5b48f95edddfe71e5718))
* qa findings — fail-closed gate wiring, ignore exclusion, command backpressure, token caching, backoff jitter ([d11867e](https://github.com/7K-Inari/inari-agent/commit/d11867e96bf405314399c0df33e845c7a332b201))
* **release:** resolve env-context and module-path bugs in release pipeline ([d38ee31](https://github.com/7K-Inari/inari-agent/commit/d38ee31da96c618003af6cd276e34f9bf3e71a24))

## [0.1.0]

### Features

* Initial tenant-cluster agent: registration/bootstrap, capability discovery watches, gRPC client, ArgoCD command proxy (plan §5.3).
