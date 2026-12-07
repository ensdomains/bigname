# Official Sepolia deployment coverage

`manifests/sepolia` selects the official 2026-12-07 Sepolia redeploy at contracts-v2
`2d1a5f274e412234055768ee10aa4aeb09f380b9`. Upstream deployed a fresh ENSv2 set
on 2026-12-07
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/.deployment.json:L4 @ ens_v2_sepolia_20261207@2d1a5f27),
and on chain the managed Universal Resolver proxy moved to its
implementation at block `12287625` ([resolver and discovery
coverage](#resolver-and-discovery-coverage); the pinned artifacts carry no upgrade
receipt), so the 2026-10-01 deployment the manifests previously selected no
longer decides resolution. Its contracts are dropped, not kept as retired history: no Sepolia
manifest names them, and Sepolia's ENSv2 history starts with the new set.

The pinned commit is the head of a contracts-v2 pull request that was not merged when the
manifests were written. The pin names the commit, so a later squash merge does not change it.

The redeploy changes registry behavior that the unchanged event ABI does not show. After
`LabelRegistered`, a registration now emits `SubregistryUpdated` and `ResolverUpdated` before
`TokenResource`, the owner's role grant and the mint. The 2026-10-01 registry emitted the mint,
`TokenResource` and the role grant first, and the pointers last.
`LabelUnregistered` now also clears the entry's resolver and subregistry without their own
events. Interpret restates a registration's pointers with the resource at its `TokenResource`
log, whether its token has a name, a shadow name or none yet, so the name serves them ([History](projections.md#history)), and its unregister handling
already clears the pointers on the unregistered resource. A role change regenerates the token
only when it changes a regeneration role, and
`ROLE_RENEW` is checked on the registry root only. The registries define `ROLE_CAN_TRANSFER`
at bit 28 ([permission powers vocabulary](api-v1.md#permission-powers-vocabulary)).
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L500-L518 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261001/contracts/src/registry/PermissionedRegistry.sol:L500-L513 @ ens_v2_sepolia_20261001@07e55a05)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L226-L239 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L243-L255 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/PermissionedRegistry.sol:L587-L600 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/registry/libraries/RegistryRolesLib.sol:L43-L48 @ ens_v2_sepolia_20261207@2d1a5f27)

The following inventory accounts for every entry in the pinned address list.
A helper's presence does not grant indexed ownership, records, or permissions.
Existing capability flags and unsupported responses retain their documented
scope; this change does not add DNS, payment-token, smart-account, or pricing APIs.

| Artifact | Address | Admission or boundary |
|---|---|---|
| `BatchRegistrar` | `0xd8b9a9238df9b3624089dec79ddd2ebe43f668b9` | ens_v2_migration_l1 / batch_registrar sender metadata; registry logs remain authoritative. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/BatchRegistrar.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `BoxedENSURIRenderer` | `0x22f0e42acc9e5348c7029bb2b43ddddd9bee16f6` | Token metadata URI renderer; no indexed token metadata. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/BoxedENSURIRenderer.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ContractNamer` | `0x6f29ff272c31f69f2ae7f203b53aa078ff2059c5` | Contract naming dependency; no indexed contract-account names or permissions. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ContractNamer.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `DefaultReverseRegistrarAdapter` | `0x5acba9ec61155bb73399fd10db66dd480419b9fa` | Default reverse helper; it writes through the ENSv1 `DefaultReverseRegistrar` `0x4F382928805ba0e23B30cFB75fC9E848e82DFD47`, whose `NameForAddrChanged` intake belongs to ens_v1_reverse_l1 / default_reverse_registrar. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/DefaultReverseRegistrarAdapter.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/reverse-registrar/DefaultReverseRegistrarAdapter.sol:L64-L75 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/DefaultReverseRegistrarAdapter.json:L324 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v1/deployments/sepolia/DefaultReverseRegistrar.json:L2 @ ens_v1@91c966f) |
| `DNSAliasResolver` | `0x9f86c1ae1a76b24c052d5a8600bd91b0e24e650b` | DNS resolution dependency; no indexed DNS record inventory. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/DNSAliasResolver.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `DNSSECGatewayProvider` | `0xc0f6d3f874ae97639895a4392c80aec3b1f25f1b` | CCIP-read gateway dependency; no indexed gateway policy. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/DNSSECGatewayProvider.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `DNSTLDResolver` | `0x03c022ad16fac585aa876572dc57834dbfddb51f` | DNS resolution dependency; no indexed DNSSEC verifier inventory. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/DNSTLDResolver.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `DNSTXTResolver` | `0x132a93ab3088fa1afd9898d54473d8fe09e71d13` | DNS resolution dependency; no indexed DNS TXT inventory. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/DNSTXTResolver.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ENSURIRenderer` | `0xe0e7b79388a30dfc4b7c32dc6e9679be35a732b7` | Token metadata URI renderer; no indexed token metadata. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ENSURIRenderer.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ENSV1Resolver` | `0x551480f1492c616526badad2c84ae3e13524c9f6` | ens_v2_resolver_l1 / ensv1_mirror_resolver (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ENSV1Resolver.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ENSV2Resolver` | `0x81cdbb344f99a3467f0c1e00a6a14b4998a68b11` | Resolver routing dependency; no indexed record inventory. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ENSV2Resolver.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ETHRegistrar` | `0xcb652d346b20cddeccae9083bcf4b3a0a7999e4c` | ens_v2_registrar_l1 / registrar (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRegistrar.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ETHRegistry` | `0x8883ad83d864b980e4e59616064435a3e4e13da0` | ens_v2_registry_l1 / registry (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRegistry.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ETHRenewerV1` | `0x1deb5c9fbaeeaf507a812c955c62f456f439561c` | ens_v2_migration_l1 / ens_v1_renewal_bridge (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ETHRenewerV1.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `Graveyard` | `0x561645a7a1a12da2224fcafbce6f53ba12aa38d6` | ens_v2_migration_l1 / graveyard (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/Graveyard.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `HCAOwnerAndSessionValidator` | `0xd7b6f9a5778354791184ebdac88c68e8d737730a` | Smart-account validation dependency; no indexed session permissions. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/HCAOwnerAndSessionValidator.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `HCAUpgradeSet` | `0xa927f37240538f30a60ff5dc721741a08c6babd4` | Smart-account upgrade policy; no indexed session or upgrade-policy inventory. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/HCAUpgradeSet.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `LabelStore` | `0xe27be035df66c5b480f518b583a80b154a6d70a8` | Label storage helper; standalone Label announcements are not indexed as name registrations. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LabelStore.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `LockedMigrationController` | `0x9d922711a70a824c56aeebf23cee08b016779d7f` | ens_v2_migration_l1 / locked_migration_controller. It is an EIP173Proxy owned by the Sepolia deployer, declared at the proxy address from the proxy's own receipt block `12287230`, as on mainnet. Its implementation `0xa882d806b6157af58884e3c89eca458eeea92b17` is not declared: Interpret reads the controller only as the `sender` of factory and registry logs, and a delegatecall proxy's sender is the proxy. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Proxy.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Proxy.json:L201 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Implementation.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ManagedUniversalResolverProxy` | `0x6d80F2172CFdEc5730fE683860C33d26fC42e6F1` | ens_execution / universal_resolver_managed: intermediate execution proxy, `Upgraded` admitted from block `10922008` for monitoring. It has no independent indexed authority. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ManagedUniversalResolverProxy.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `MigrationHelper` | `0x20abfac81b953bf291422e167bd30de978c9a0af` | ens_v2_migration_l1 / migration_helper (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/MigrationHelper.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `MockDAI` | `0x2a1bbd2b307672e848de4b3de9360b0e3407155e` | Test payment token; token transfers are outside naming intake. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/MockDAI.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `MockUSDC` | `0xf1ec463d35890e30a0cc58250db3d10da59966d6` | Test payment token; token transfers are outside naming intake. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/MockUSDC.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `PermissionedResolverImpl` | `0x2d686e0a740e7bae291e2ebb342f0222a1ccfe9c` | resolver implementation admission metadata; its `Upgraded` announcement watch starts at its creation block `12287168`. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PermissionedResolverImpl.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PermissionedResolverImpl.json:L2250 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `PublicResolverSet` | `0xbec5cda9e4fa356680779ef7a7a94b7743a0a56e` | Migration resolver allowlist; no independently served allowlist inventory. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PublicResolverSet.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `PublicResolverV2` | `0x744da9061f3bfb2e4fbfbc76d312b590126b471c` | ens_v2_resolver_l1 / public_resolver_v2 (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/PublicResolverV2.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `RegistryUpgradeSet` | `0xdd03050e430610faa55c0da52eb6577fa03279c3` | Registry upgrade allowlist; actual instance Upgraded observations govern indexing. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/RegistryUpgradeSet.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `ReverseRegistrarAdapter` | `0xd882ee8e4fae38eb6ba86dfb7c858c57a7548550` | Delegates reverse writes; intake belongs to the canonical ReverseRegistrar. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ReverseRegistrarAdapter.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `RootBatchRegistrar` | `0x4fb3a04e33f403bb2a9598091f73b72f3e6ef662` | Batch submission helper; naming effects come from registry logs. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/RootBatchRegistrar.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `RootRegistry` | `0x256e2630f8d137066320be9c5cd8fa9766e428f0` | ens_v2_root_l1 / root_registry (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/RootRegistry.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `StandaloneHCAFactory` | `0x28fff1372621b49a54f21b68baa77991ba7abf5a` | Smart-account factory; HCA deployment is outside indexed naming ownership. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/StandaloneHCAFactory.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `StandaloneHCAImplementation` | `0x33a32aecf5309da11d03bf21478e6b7c41d9f75e` | Smart-account implementation; module/session state is outside indexed naming permissions. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/StandaloneHCAImplementation.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `StandardRentPriceOracle` | `0xf8ab1ff8590e48577aa37932efe504a68af79998` | Registration pricing dependency; no indexed pricing API. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/StandardRentPriceOracle.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `TemporaryDNSRegistrar` | `0x63f2e39ce06851185eba8cd85d7a2ca249a35d63` | Root-registry sender metadata, not admitted. Its `syncTLD` registers a public-suffix TLD on the RootRegistry or resets its resolver there, so every naming effect is a RootRegistry `LabelRegistered` or `ResolverUpdated` log that ens_v2_root_l1 admits, with this contract as `sender`. Its only own event is `OwnershipTransferred`. Root logs remain authoritative. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/TemporaryDNSRegistrar.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/dns/TemporaryDNSRegistrar.sol:L90-L111 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `UniversalHelper` | `0x11965c28990f0004ee4bc83a00421bd6e1b8e4f1` | Read helper; no independently indexed state. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UniversalHelper.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `UniversalResolverV1` | `0x1a5865c41a14a0865a5465d97c4c6168a12516d7` | Standalone ENSv1 Universal Resolver with no events, not admitted. No proxy bigname reads points at it: `ens_execution` verifies both authority arms through the client-facing proxy, which reaches UniversalResolverV2. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UniversalResolverV1.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) (upstream: .refs/ens_v2_sepolia_20261207/contracts/src/universalResolver/UniversalResolverV1.sol:L12 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `UniversalResolverV2` | `0x9dbc433205fb8611bd8a31d1b7d851e29a3e02ee` | Execution implementation behind the declared entrypoint. It is listed in `ens_execution`'s `universal_resolver_implementations`, so the monitoring reports the proxies against it. The managed proxy moved to it at block `12287625`. It does not decide the [Universal Resolver cutover](glossary.md#universal-resolver-cutover). (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UniversalResolverV2.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `UnlockedMigrationController` | `0x2ef97622168416501795149d14ca7c7ae9f5bd47` | ens_v2_migration_l1 / unlocked_migration_controller (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UnlockedMigrationController.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `UpgradableUniversalResolverProxy` | `0xeEeEEEeE14D718C2B47D9923Deab1335E144EeEe` | ens_execution / universal_resolver, `Upgraded` admitted from block `8928790` (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UpgradableUniversalResolverProxy.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `UserRegistryImpl` | `0xfbf40d9eb1938c88609144c0307343a0ff42d1f1` | Registry implementation; instances enter through RegistryCreated, not direct implementation ownership. (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UserRegistryImpl.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `VerifiableFactory` | `0x85dd30ad2f0ab38a1e30512ca086f2b64c37ec2e` | ens_v2_migration_l1 / verifiable_factory (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/VerifiableFactory.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |
| `WrapperRegistryImpl` | `0x5e3f47539c2f3792a8ebf71e420f957ddf07f5dc` | ens_v2_migration_l1 / wrapper_registry_implementation (upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/WrapperRegistryImpl.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27) |

## Historical intake and deployment replacement

The new migration controllers bind the canonical Sepolia ENSv1 NameWrapper,
and the mirror resolver binds the canonical ENSv1 registry. Preserve the canonical
ENSv1 registry, registrar, wrapper and declared resolver history; the hackathon's
separate ENSv1 addresses are not part of this corpus.
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/LockedMigrationController_Implementation.json:L724 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ENSV1Resolver.json:L764 @ ens_v2_sepolia_20261207@2d1a5f27)

The canonical ReverseRegistrar is also declared for reverse-claim keys.
(upstream: .refs/ens_v1/deployments/sepolia/ReverseRegistrar.json:L2 @ ens_v1@91c966f)
Start fresh intake at block zero: some retained ENSv1 resolver provenance and the
long-lived Universal Resolver proxy have no exact creation receipt in the
admitted artifact set. Zero is a conservative lower bound, not a deployment date.
New ENSv2 declarations use their individual deployment receipt blocks.

A fresh database follows the same steps: initialize it with the current
migrations and phase schema and run ingestion through verified live follow.
A database that already indexed the 2026-10-01 deployment does not need a
reset. The redeploy ships as version 3 of the six ENSv2 families under a new
deployment epoch, and manifest synchronization retires the dropped addresses
and stamps the Ingest, Interpret and Project redo that re-derives Sepolia
without them. The release entry in
[`deployment.md`](deployment.md#sepolia-ensv2-redeploy-of-2026-12-07) gives
the order and the stamped range. Raw facts the dropped contracts emitted stay
stored, as raw facts always do. Their registries announced themselves with
`RegistryCreated`, so like any self-announced registry they remain indexable,
but they are not reachable from the admitted root and name nothing. On an
upgraded database their writes after the synchronization head are ignored; see
the release entry.

## Resolver and discovery coverage

The canonical Universal Resolver proxy `0xeEeEEEeE14D718C2B47D9923Deab1335E144EeEe` remains the
request entrypoint. The manifest admits both `ens_v1` and `ens_v2` verified authority arms through
it. The evidence for the ENSv2 arm has two parts of different strength.

What the pinned artifacts prove: the `UniversalResolverV2` implementation at
`0x9dbc433205fb8611bd8a31d1b7d851e29a3e02ee` was constructed with the new RootRegistry
`0x256e2630f8d137066320be9c5cd8fa9766e428f0` as its first argument, which the constructor stores
as the immutable `ROOT_REGISTRY` that resolution starts from.
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UniversalResolverV2.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UniversalResolverV2.json:L1634 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/universalResolver/UniversalResolverV2.sol:L20 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/src/universalResolver/UniversalResolverV2.sol:L29-L38 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/RootRegistry.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)
The pinned deployment notes also describe the intended route: on Sepolia the long-lived proxy
already points at the managed proxy `0x6d80F2172CFdEc5730fE683860C33d26fC42e6F1`, and a fresh
deployment's only on-chain change is `upgradeTo(newImplementation)` on that managed proxy.
(upstream: .refs/ens_v2_sepolia_20261207/contracts/docs/universalResolver.md:L16-L17 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/docs/universalResolver.md:L26 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/script/deploy-constants.ts:L26-L28 @ ens_v2_sepolia_20261207@2d1a5f27)
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/ManagedUniversalResolverProxy.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)

What the pinned artifacts do not prove: that the `upgradeTo` was executed. Both proxy artifacts
carry an address and ABI only, with empty constructor arguments and no transaction receipt, so
no checked-in file shows which implementation either proxy currently targets.
(upstream: .refs/ens_v2_sepolia_20261207/contracts/deployments/sepolia/UpgradableUniversalResolverProxy.json:L2 @ ens_v2_sepolia_20261207@2d1a5f27)

The only evidence for the live route is one read-only on-chain call, which is not reproducible
from the pins: on 2026-12-07 an `eth_call` of `ROOT_REGISTRY()` on the entrypoint proxy
`0xeEeEEEeE14D718C2B47D9923Deab1335E144EeEe` on Ethereum Sepolia, at block `12288775`,
returned `0x256e2630f8d137066320be9c5cd8fa9766e428f0`, the new RootRegistry, and the managed
proxy's ERC-1967 implementation slot held `0x9dbc4332…`. A head read is not a
fixed-block proof of any other block. It shows the proxy route reached a V2
implementation bound to the declared root at that time, and nothing about later blocks: either
proxy's admin can re-point it. Bigname does not yet check the root binding at request time;
[#906](https://github.com/ensdomains/bigname/issues/906) tracks that missing runtime check. Until
it lands, repeat the `ROOT_REGISTRY()` call during rollout and after any announced Universal
Resolver upgrade, and treat a different result as a reason to stop serving ENSv2 verified reads.

The indexed side reads the route from chain data for monitoring: `ens_execution` admits both
proxies' `Upgraded` events and lists `UniversalResolverV2` as the implementation the proxies
are reported against. On chain the long-lived
proxy moved to the managed proxy at block `10928435`, and the managed proxy reached the new
`UniversalResolverV2` at block `12287625` (log 264 of transaction
`0x98d6d20ef5789e94d5e547740c4098c9b50f022ea6c2c309a420db8ea9735b88`) after earlier
implementations, one rollback, the 2026-09-15 deployment's `0x5d25c1d6…` and the 2026-10-01
deployment's `0x24e1d8e0…` (installed at `11821680`), both now unlisted. The transactions are
in `docs/upstream.md` ("Sepolia Universal Resolver proxies admitted from chain evidence").

The route does not decide the
[Universal Resolver cutover](glossary.md#universal-resolver-cutover). Sepolia is cut over because
its profile admits the redeploy's root registry, and it reads as cut over for its whole retained
history. That includes the blocks before `12287625`, when clients still resolved through an
earlier implementation ([known divergence](upstream.md#known-divergences)). A later upgrade to
an unlisted implementation moves no name. The phase runner reports it
([deployment](deployment.md#universal-resolver-cutover-gauges-and-alert)). This does not replace
the request-time root check above.

Registry instances retain announcement-based admission. Resolver proxies require
the declared PermissionedResolver implementation and canonical upgrade evidence.
The directly declared PublicResolverV2 keeps the existing address/text/contenthash
and version-boundary subset, plus the standard `ABIChanged` event that the ABI
content-type inventory reads and the `NameChanged` event that reverse claims read
through a reverse node's resolver; it does not claim exhaustive DNS, pubkey,
or permission enumeration. The exact ENSV1 mirror declaration uses the canonical
ENSv1 registry's projected records. ABI matching includes argument types and
indexed positions, not just event names.
