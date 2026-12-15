# Changelog

## 1.0.0 (2026-12-15)


### ⚠ BREAKING CHANGES

* canonical indexing requires an explicit network or genesis. Rebuild pre-checkpoint history in a fresh database. Malformed and oversized analysis requests now return HTTP 400.

### Features

* add /api/* JSON endpoints for blocks/pool-stats/analysis/tip-info/health ([8949aa2](https://github.com/Jagtech-Services/go-tari-explorer/commit/8949aa2de9d815e7881f14aedf3ed5d2f57906cc))
* add OpenAPI 3.0 spec for /api/* with served Swagger UI ([2cc4b49](https://github.com/Jagtech-Services/go-tari-explorer/commit/2cc4b497d3ad2bf3df2c4415e09be8bcbe6d1913))
* **analysis:** add historical analysis views (algo distribution, pool share, block time, difficulty) ([4bd495c](https://github.com/Jagtech-Services/go-tari-explorer/commit/4bd495c9730fafac28c3d0ef867b2ee1bcffd394))
* **analysis:** add per-bucket data tables to historical-analysis views ([61a157b](https://github.com/Jagtech-Services/go-tari-explorer/commit/61a157b67a25b4977fc095e798f95faee4144442))
* **analysis:** add per-bucket mean/median/stddev/max to block-time table ([4269239](https://github.com/Jagtech-Services/go-tari-explorer/commit/4269239c6243b7da16888005c119c6df0d9013e8))
* **analysis:** add Rewards by Algo and Rewards by Pool views ([282dd26](https://github.com/Jagtech-Services/go-tari-explorer/commit/282dd26ac8f7686d0258e664c33b3daf69cb97f7))
* **analysis:** default historical-analysis views to last 10,000 blocks ([4b541be](https://github.com/Jagtech-Services/go-tari-explorer/commit/4b541beeb50b1b88bd21879e75b14fb50d8f48b3))
* **analysis:** general pool-tag-family merge + per-pool algo breakdown ([5ae821c](https://github.com/Jagtech-Services/go-tari-explorer/commit/5ae821c2b15bbe8358b9bc9815f9b6fed59f5306))
* **api:** expose live lookups and exact values across consistent explorer views ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([9fb9dca](https://github.com/Jagtech-Services/go-tari-explorer/commit/9fb9dca51910219fa5085fd9e57a3d3fd3f44f72))
* capture and display REAL achieved PoW difficulty on block detail page ([f38ed0d](https://github.com/Jagtech-Services/go-tari-explorer/commit/f38ed0db2f7230a4519788998356a60786ce16bb))
* **db:** add height-bucketed pow-algo aggregation query and cmd/algobuckets ([62b6ee1](https://github.com/Jagtech-Services/go-tari-explorer/commit/62b6ee11c73d47b164ec540b6bd52896d1082aa4))
* **db:** capture coinbase reward value in reward_micro_minotari ([45b3a36](https://github.com/Jagtech-Services/go-tari-explorer/commit/45b3a360aac4780655cc87a95e5570054745979d))
* **db:** decompose blocks table into full BlockHeader+ProofOfWork schema ([b182cd5](https://github.com/Jagtech-Services/go-tari-explorer/commit/b182cd5fe98e9caf0dbb49e9ef5d74be7fee5599))
* **difficulty:** add live per-algo current-difficulty stat cards ([0a5ff07](https://github.com/Jagtech-Services/go-tari-explorer/commit/0a5ff07780945c869eee9bf6b90b62964acb6b8c))
* **mempool:** nodeclient GRPC wrapper + mempool_snapshots schema + poller ([4a482be](https://github.com/Jagtech-Services/go-tari-explorer/commit/4a482be3d446f4b7432759f4fa3b4cb470777c4c))
* **ops:** measure retention, test alert rules and document recovery ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([f628e75](https://github.com/Jagtech-Services/go-tari-explorer/commit/f628e751f8dd1abfd66d2405e1b6243140998b77))
* **poolattr:** add bare Jagtech coinbase-extra prefix (WUF dropped) ([2f7423e](https://github.com/Jagtech-Services/go-tari-explorer/commit/2f7423efd351ae720d6efd74f38b8a040465abe7))
* **poolattr:** recognize GCPOOL-SOLO as legacy SupportXTM own-pool tag ([1766685](https://github.com/Jagtech-Services/go-tari-explorer/commit/1766685db99adcfa21aca0640a31ff2e8499ce40))
* **poolattr:** recognize supportxtm- as a second own-pool prefix ([1f3e1a0](https://github.com/Jagtech-Services/go-tari-explorer/commit/1f3e1a03a52429e4b23a1f20c9aa518080c04748))
* **poolstats:** add nodejs-pool stats client and pool-stats page ([8cc9061](https://github.com/Jagtech-Services/go-tari-explorer/commit/8cc9061eedbdae7adfd4b1d9c1737e3facb0e4c3))
* **reattribute:** add one-shot pool_tag recompute CLI tool ([8a8aea1](https://github.com/Jagtech-Services/go-tari-explorer/commit/8a8aea19b95744500fcd7894f95856c934bf090c))
* **reconcile:** compare indexed history with archive bodies and a header witness ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([bdcd39c](https://github.com/Jagtech-Services/go-tari-explorer/commit/bdcd39c476854f86d8a19e0f2b9934d11e756945))
* **reindex-rewards:** add one-shot GRPC backfill tool for reward_micro_minotari ([c5508db](https://github.com/Jagtech-Services/go-tari-explorer/commit/c5508db5a3229588f830d1d550bd4ca688538873))
* scaffold go-tari-explorer v1 (nodeclient, poolattr, db, indexer, server) ([95a764f](https://github.com/Jagtech-Services/go-tari-explorer/commit/95a764feda00f70d850a557831ec76073d26bbfb))
* **search:** index payment creations and spends with canonical blocks ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([b4383e8](https://github.com/Jagtech-Services/go-tari-explorer/commit/b4383e856fa48df9bfcd535d86480d0fd5727090))
* **server:** dense table layout for front-page At-a-Glance panel ([be2c3b0](https://github.com/Jagtech-Services/go-tari-explorer/commit/be2c3b09571c011a2a3601d3c0f45f57687d6eab))
* **server:** front-page recent-blocks/mempool stats panels + /mempool routes ([5cc1475](https://github.com/Jagtech-Services/go-tari-explorer/commit/5cc147531fe02482c7cbb5b14923dbfe2cff1283))
* **server:** humanize large numbers with comma thousands-grouping ([0e8b2d1](https://github.com/Jagtech-Services/go-tari-explorer/commit/0e8b2d1b988b6a05c77430be2fba480d44da7ba6))
* **server:** move current difficulty into algo glance table ([241eb72](https://github.com/Jagtech-Services/go-tari-explorer/commit/241eb7242396a8f844560af2c75523c7c3ed33e4))
* **server:** pre-launch hardening for public exposure at explore.tari.jagtech.io ([f7298c6](https://github.com/Jagtech-Services/go-tari-explorer/commit/f7298c60a3b11556ff649ac548179fdb3f585fc0))
* **server:** source front-page current-difficulty column from template_difficulty_snapshots ([a810a61](https://github.com/Jagtech-Services/go-tari-explorer/commit/a810a61e8758be998101b34fc6096682d737c16c))
* **server:** split front-page avg difficulty per-algo in Algo column ([66c23ac](https://github.com/Jagtech-Services/go-tari-explorer/commit/66c23ac767c50c2d15ea4234ebdbff0fac40200b))
* **server:** split front-page stats into Pool/Algo/Mempool columns ([cd6e698](https://github.com/Jagtech-Services/go-tari-explorer/commit/cd6e698ba64071a0fb157d1b5c32a3ffbfa0865e))
* show TIP-004 adjusted difficulty column in blocks list table ([d1a71cd](https://github.com/Jagtech-Services/go-tari-explorer/commit/d1a71cd3c8a62f769d5f01190a2efa2541c9fbd5))
* surface TIP-004 adjusted ("real") target difficulty alongside raw difficulty ([41ed924](https://github.com/Jagtech-Services/go-tari-explorer/commit/41ed924897a8cb37088a7996794b81e9db30d373))
* **templatepoller:** capture live per-algo next-block target difficulty ([b715d84](https://github.com/Jagtech-Services/go-tari-explorer/commit/b715d84e287a415e75fb7b5562e477ced499cc8e))
* **txcheck:** add per-kernel/output persistence, search, and live tx-state lookup ([448c4c6](https://github.com/Jagtech-Services/go-tari-explorer/commit/448c4c6911e0fb4201b0b680dfe4f3b6b24980b8))


### Bug Fixes

* **analysis:** humanize block-time table bucket/sample columns ([46f3ee4](https://github.com/Jagtech-Services/go-tari-explorer/commit/46f3ee4dd1430a13f32a36ad956f9c3d9bc80651))
* **analysis:** split difficulty chart into per-algo series ([0b3e8a2](https://github.com/Jagtech-Services/go-tari-explorer/commit/0b3e8a2a49a43aa49e9886a8d121bdd21ce45000))
* correct /api/docs dark-theme contrast and update openapi.yaml servers list ([ea3a541](https://github.com/Jagtech-Services/go-tari-explorer/commit/ea3a54171d6afc98a0204100059834283a7cf3ad))
* cover parameter/response description text and input backgrounds in /api/docs dark theme ([0715fdc](https://github.com/Jagtech-Services/go-tari-explorer/commit/0715fdc92bcedfc5880270774da9cd1ec65f1730))
* **db:** outputs.maturity overflow on real mainnet data ([4b0ef95](https://github.com/Jagtech-Services/go-tari-explorer/commit/4b0ef95b5c07bfddce07e6a6810648634ab49392))
* **db:** reject orphan-only restores before serving or bootstrap ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([20b1b38](https://github.com/Jagtech-Services/go-tari-explorer/commit/20b1b3873aea28a55c9875442cf2c01d0bcaf727))
* **db:** roll back legacy indexers before they lose payment references ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([945556a](https://github.com/Jagtech-Services/go-tari-explorer/commit/945556a721532f17d9d6860e0b01385c254202c9))
* **indexer:** retain partial work and validate fork and archive handoffs ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([977c4f7](https://github.com/Jagtech-Services/go-tari-explorer/commit/977c4f77845a81cc949b579993c0f0925c925696))
* **observations:** preserve target precision, timestamps and mempool ranges ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([380ad0d](https://github.com/Jagtech-Services/go-tari-explorer/commit/380ad0d8e0454f2c39f88badaa64d7817f94fa7a))
* **poolattr:** correct bare Jagtech tagLen 12-&gt;9 (PR [#28](https://github.com/Jagtech-Services/go-tari-explorer/issues/28) / 2f7423e) ([b580741](https://github.com/Jagtech-Services/go-tari-explorer/commit/b580741cb05404ec0278aafd3b97f34fd6f6573a))
* **poolattr:** populate PoolTag with printable label on unknown coinbase-extra fallback ([0d0fe76](https://github.com/Jagtech-Services/go-tari-explorer/commit/0d0fe7603b185782a5d9359c2b34daa75427a60f))
* **poolattr:** support NUL-delimited coinbase-extra tags ([660105b](https://github.com/Jagtech-Services/go-tari-explorer/commit/660105b6bdb2c045fc7c42736d91104ee56a4cec))
* **poolattr:** truncate own-pool tags to canonical 12-byte identifier ([5ae821c](https://github.com/Jagtech-Services/go-tari-explorer/commit/5ae821c2b15bbe8358b9bc9815f9b6fed59f5306))
* publish verified Tari ranges and reconcile explorer views ([007c8b0](https://github.com/Jagtech-Services/go-tari-explorer/commit/007c8b09c5b1c7ba37a96e142d47429058e0d630))
* **repair:** preview in read-only snapshots and bound archive body pages ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([451fb56](https://github.com/Jagtech-Services/go-tari-explorer/commit/451fb561e6b67f869b1f5d434d982e350f51e3d0))
* **reports:** preserve block time precision and snapshot status ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([fb18b86](https://github.com/Jagtech-Services/go-tari-explorer/commit/fb18b8659946bb1013e30b0d06a7b7157271f7a7))
* **server:** comma-group formatMicroMinotari's integer part ([b69382c](https://github.com/Jagtech-Services/go-tari-explorer/commit/b69382c79795070168804491b2074546760fe100))
* **ui:** expose payment evidence and spend times in search ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([bdf95c8](https://github.com/Jagtech-Services/go-tari-explorer/commit/bdf95c898153ee5049e58c149b9e132499a09f64))
* **ui:** label recent recorded mempool counts during live outages ([#37](https://github.com/Jagtech-Services/go-tari-explorer/issues/37)) ([217c7d0](https://github.com/Jagtech-Services/go-tari-explorer/commit/217c7d0809dd67bf9a50be8c29d4a16222c1837e))


### Performance Improvements

* **db:** bound block-time scans and seek missing mining algorithms ([b2f10ff](https://github.com/Jagtech-Services/go-tari-explorer/commit/b2f10ff89aed290e05897eef5af20dab5e997740))
