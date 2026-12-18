> **This file is no longer updated.** Release notes for later versions are on
> [GitHub Releases](https://github.com/camunda/orchestration-cluster-api-go/releases):
> releases no longer commit to the release branch (camunda/sdk-infra#157).

# [11.0.0-alpha.49](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.48...v11.0.0-alpha.49) (2026-12-17)


### Bug Fixes

* **worker:** back off activation errors per the poll contract ([#406](https://github.com/camunda/orchestration-cluster-api-go/issues/406)) ([eb91fd1](https://github.com/camunda/orchestration-cluster-api-go/commit/eb91fd147d64743545b313317d3d97b1a94ec480)), closes [#403](https://github.com/camunda/orchestration-cluster-api-go/issues/403)

# [11.0.0-alpha.48](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.47...v11.0.0-alpha.48) (2026-12-17)


### Features

* fail fast on 429/503 for initiating calls, opt-in retry ([#398](https://github.com/camunda/orchestration-cluster-api-go/issues/398)) ([3385b2b](https://github.com/camunda/orchestration-cluster-api-go/commit/3385b2bc1b2bc3fe284cbd7d23370803c8f783e1)), closes [#396](https://github.com/camunda/orchestration-cluster-api-go/issues/396)

# [11.0.0-alpha.47](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.46...v11.0.0-alpha.47) (2026-12-16)


### Bug Fixes

* don't auto-retry createProcessInstance after an unknown outcome ([#394](https://github.com/camunda/orchestration-cluster-api-go/issues/394)) ([8fa4b5c](https://github.com/camunda/orchestration-cluster-api-go/commit/8fa4b5c1b413d63a82d6bb34f7ecd06be2b4e7a1)), closes [#393](https://github.com/camunda/orchestration-cluster-api-go/issues/393)

# [11.0.0-alpha.46](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.45...v11.0.0-alpha.46) (2026-12-14)


### Bug Fixes

* decode every cluster restore operation discriminator value ([#372](https://github.com/camunda/orchestration-cluster-api-go/issues/372)) ([4df77ef](https://github.com/camunda/orchestration-cluster-api-go/commit/4df77ef0daaeb7de53895aca9187167030bd090e))

# [11.0.0-alpha.45](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.44...v11.0.0-alpha.45) (2026-12-13)


### Bug Fixes

* **worker:** back off failed activations with the kernel RetryDelay ([#368](https://github.com/camunda/orchestration-cluster-api-go/issues/368)) ([1bbac05](https://github.com/camunda/orchestration-cluster-api-go/commit/1bbac0554971a738e7e3df6fb30727b0ebc69ec5)), closes [#367](https://github.com/camunda/orchestration-cluster-api-go/issues/367)

# [11.0.0-alpha.44](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.43...v11.0.0-alpha.44) (2026-12-11)


### Bug Fixes

* **deps:** update module golang.org/x/net to v0.64.0 [security] ([#364](https://github.com/camunda/orchestration-cluster-api-go/issues/364)) ([e5c8c47](https://github.com/camunda/orchestration-cluster-api-go/commit/e5c8c47e3c68b8b340a92db542c47b6dc20097a1))

# [11.0.0-alpha.43](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.42...v11.0.0-alpha.43) (2026-12-09)


### Bug Fixes

* decode user tasks from servers that omit displayName ([#341](https://github.com/camunda/orchestration-cluster-api-go/issues/341)) ([d85502d](https://github.com/camunda/orchestration-cluster-api-go/commit/d85502df1af86a020658da9a73531d72c66feb16))
* **worker:** clamp the activation batch size at the int32 conversion ([#338](https://github.com/camunda/orchestration-cluster-api-go/issues/338)) ([dfed733](https://github.com/camunda/orchestration-cluster-api-go/commit/dfed7333ef6ff9d190b12a80e19c649fd20ed59c))
* **worker:** convert the activation batch size inside its bound check ([#342](https://github.com/camunda/orchestration-cluster-api-go/issues/342)) ([2142815](https://github.com/camunda/orchestration-cluster-api-go/commit/214281548d5a99e7c7154b71b2c7bc4d75cb6326)), closes [#338](https://github.com/camunda/orchestration-cluster-api-go/issues/338)


### Features

* add example coverage for searchCases ([#340](https://github.com/camunda/orchestration-cluster-api-go/issues/340)) ([22387a9](https://github.com/camunda/orchestration-cluster-api-go/commit/22387a9353e0c0aaed7d89d1d30d698c0c48b01a))
* extract the contract kernel and replay the golden traces ([#335](https://github.com/camunda/orchestration-cluster-api-go/issues/335)) ([3af3f82](https://github.com/camunda/orchestration-cluster-api-go/commit/3af3f828ab125dba2e4e9be77cc737df43da0813)), closes [#283](https://github.com/camunda/orchestration-cluster-api-go/issues/283)

# [11.0.0-alpha.42](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.41...v11.0.0-alpha.42) (2026-12-07)


### Bug Fixes

* let job handlers set every fail, error and complete request field ([#330](https://github.com/camunda/orchestration-cluster-api-go/issues/330)) ([1abb0f2](https://github.com/camunda/orchestration-cluster-api-go/commit/1abb0f22daa31420d6f94b46c6d073a1089173a2)), closes [#329](https://github.com/camunda/orchestration-cluster-api-go/issues/329)

# [11.0.0-alpha.41](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.40...v11.0.0-alpha.41) (2026-12-07)


### Bug Fixes

* give the OAuth token client the SDK TLS material and guard post-quantum TLS ([#313](https://github.com/camunda/orchestration-cluster-api-go/issues/313)) ([3aa944a](https://github.com/camunda/orchestration-cluster-api-go/commit/3aa944a806e5eb86333033d58ce8ba3852fccc98)), closes [#312](https://github.com/camunda/orchestration-cluster-api-go/issues/312)
* warn about a raw job command's unknown outcome when it becomes unknown ([#274](https://github.com/camunda/orchestration-cluster-api-go/issues/274)) ([ae9719a](https://github.com/camunda/orchestration-cluster-api-go/commit/ae9719a62cc65628acaefbfecda6e6118b0a19f6))
* **worker:** settle Falcon job commands on Nano's commandResult ack ([#318](https://github.com/camunda/orchestration-cluster-api-go/issues/318)) ([021292f](https://github.com/camunda/orchestration-cluster-api-go/commit/021292f266f811bd355bd0edbbe1013bc1d229fa)), closes [#316](https://github.com/camunda/orchestration-cluster-api-go/issues/316)


### Features

* add static bearer token auth strategy (BEARER) ([#315](https://github.com/camunda/orchestration-cluster-api-go/issues/315)) ([e55b6e4](https://github.com/camunda/orchestration-cluster-api-go/commit/e55b6e429ebefe4e91cfe342ddf1cc84f10d5cdf)), closes [#314](https://github.com/camunda/orchestration-cluster-api-go/issues/314)
* **tls:** warn on below-CNSA mTLS keys and document CNSA 1.0 guidance ([#326](https://github.com/camunda/orchestration-cluster-api-go/issues/326)) ([8b64aa0](https://github.com/camunda/orchestration-cluster-api-go/commit/8b64aa01a4f3df64170a02aa7eff7d351090faee)), closes [#325](https://github.com/camunda/orchestration-cluster-api-go/issues/325)

# [11.0.0-alpha.40](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.39...v11.0.0-alpha.40) (2026-12-02)


### Features

* add example coverage for getVariableHistoryItem ([#280](https://github.com/camunda/orchestration-cluster-api-go/issues/280)) ([fc42f7f](https://github.com/camunda/orchestration-cluster-api-go/commit/fc42f7faabd53c7f29df02b4988dcc519b1ccab9))

# [11.0.0-alpha.39](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.38...v11.0.0-alpha.39) (2026-12-01)


### Bug Fixes

* one redirect policy and trace identity across SDK retries and custom clients ([#305](https://github.com/camunda/orchestration-cluster-api-go/issues/305)) ([b74d161](https://github.com/camunda/orchestration-cluster-api-go/commit/b74d16104fee77203e13b4713ff3f75aeb73d526)), closes [#303](https://github.com/camunda/orchestration-cluster-api-go/issues/303)

# [11.0.0-alpha.38](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.37...v11.0.0-alpha.38) (2026-12-01)


### Bug Fixes

* keep lease identity on every client path and refuse cross-job redirects ([#302](https://github.com/camunda/orchestration-cluster-api-go/issues/302)) ([1611b53](https://github.com/camunda/orchestration-cluster-api-go/commit/1611b5335d6373be6cf4e0d9162d3605c0066047)), closes [#300](https://github.com/camunda/orchestration-cluster-api-go/issues/300) [#300](https://github.com/camunda/orchestration-cluster-api-go/issues/300)

# [11.0.0-alpha.37](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.36...v11.0.0-alpha.37) (2026-12-01)


### Bug Fixes

* attribute joined stale-refusal and current job-command errors ([#299](https://github.com/camunda/orchestration-cluster-api-go/issues/299)) ([6a50c61](https://github.com/camunda/orchestration-cluster-api-go/commit/6a50c61db373181671a20723bc1b66512ce65125)), closes [#298](https://github.com/camunda/orchestration-cluster-api-go/issues/298)

# [11.0.0-alpha.36](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.35...v11.0.0-alpha.36) (2026-12-01)


### Bug Fixes

* keep CamundaClient comparable ([#296](https://github.com/camunda/orchestration-cluster-api-go/issues/296)) ([6e268fa](https://github.com/camunda/orchestration-cluster-api-go/commit/6e268faa48ab275d3cd4d7b13d411e678b6132db)), closes [#270](https://github.com/camunda/orchestration-cluster-api-go/issues/270) [#282](https://github.com/camunda/orchestration-cluster-api-go/issues/282)

# [11.0.0-alpha.35](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.34...v11.0.0-alpha.35) (2026-11-30)


### Bug Fixes

* one job-command outcome classifier and per-activation reservations ([#287](https://github.com/camunda/orchestration-cluster-api-go/issues/287)) ([95056ef](https://github.com/camunda/orchestration-cluster-api-go/commit/95056efa5fcfeab432ef089276c9302b81c91ca2)), closes [#279](https://github.com/camunda/orchestration-cluster-api-go/issues/279) [#254](https://github.com/camunda/orchestration-cluster-api-go/issues/254) [#266](https://github.com/camunda/orchestration-cluster-api-go/issues/266)

# [11.0.0-alpha.34](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.33...v11.0.0-alpha.34) (2026-11-30)


### Bug Fixes

* key terminal-command refusals by activation identity ([#289](https://github.com/camunda/orchestration-cluster-api-go/issues/289)) ([52ee19c](https://github.com/camunda/orchestration-cluster-api-go/commit/52ee19c8dc69eb5745bd87cd6848c6933f7bd72b)), closes [#288](https://github.com/camunda/orchestration-cluster-api-go/issues/288)

# [11.0.0-alpha.33](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.32...v11.0.0-alpha.33) (2026-11-30)


### Bug Fixes

* send at most one terminal command per job activation ([#253](https://github.com/camunda/orchestration-cluster-api-go/issues/253)) ([08782b5](https://github.com/camunda/orchestration-cluster-api-go/commit/08782b5d46ca861754d395622c95663f544e8771)), closes [#252](https://github.com/camunda/orchestration-cluster-api-go/issues/252)

# [11.0.0-alpha.32](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.31...v11.0.0-alpha.32) (2026-11-30)


### Bug Fixes

* attribute job command body-read errors to the command; stop unfenced retries on a newer activation ([#270](https://github.com/camunda/orchestration-cluster-api-go/issues/270)) ([036b153](https://github.com/camunda/orchestration-cluster-api-go/commit/036b15390ef7afcbc32e8b6373685b7f560b505c)), closes [#269](https://github.com/camunda/orchestration-cluster-api-go/issues/269)

# [11.0.0-alpha.31](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.30...v11.0.0-alpha.31) (2026-11-30)


### Bug Fixes

* mark all generated-client pre-send errors at one choke point ([#272](https://github.com/camunda/orchestration-cluster-api-go/issues/272)) ([19e98dd](https://github.com/camunda/orchestration-cluster-api-go/commit/19e98ddfeb2b2ec010dc1e976b64bbbdd5a45943)), closes [#262](https://github.com/camunda/orchestration-cluster-api-go/issues/262) [camunda/orchestration-cluster-api-go#271](https://github.com/camunda/orchestration-cluster-api-go/issues/271)

# [11.0.0-alpha.30](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.29...v11.0.0-alpha.30) (2026-11-30)


### Features

* skip the automatic job command when the handler already sent a terminal one ([#263](https://github.com/camunda/orchestration-cluster-api-go/issues/263)) ([f49dd0c](https://github.com/camunda/orchestration-cluster-api-go/commit/f49dd0c8803d63d6747e3a2e9b98b705153d9168)), closes [#262](https://github.com/camunda/orchestration-cluster-api-go/issues/262)

# [11.0.0-alpha.29](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.28...v11.0.0-alpha.29) (2026-11-30)


### Bug Fixes

* omit request and response bodies from debug dumps ([#264](https://github.com/camunda/orchestration-cluster-api-go/issues/264)) ([2ae11f4](https://github.com/camunda/orchestration-cluster-api-go/commit/2ae11f495ad72173addf5ff9728f09e80c413a73)), closes [#251](https://github.com/camunda/orchestration-cluster-api-go/issues/251) [#1](https://github.com/camunda/orchestration-cluster-api-go/issues/1)

# [11.0.0-alpha.28](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.27...v11.0.0-alpha.28) (2026-11-29)


### Features

* fence job-command retries by lease token, add unfenced retry switch ([#250](https://github.com/camunda/orchestration-cluster-api-go/issues/250)) ([32314c0](https://github.com/camunda/orchestration-cluster-api-go/commit/32314c0e57efbb17a6ee4eab3dd636bcdef75c28)), closes [#249](https://github.com/camunda/orchestration-cluster-api-go/issues/249)

# [11.0.0-alpha.27](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.26...v11.0.0-alpha.27) (2026-11-29)


### Bug Fixes

* redact credentials from the generated client's debug dumps ([#251](https://github.com/camunda/orchestration-cluster-api-go/issues/251)) ([61aaf4a](https://github.com/camunda/orchestration-cluster-api-go/commit/61aaf4af0c33301710e62b6386dde090258f1ea3))

# [11.0.0-alpha.26](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.25...v11.0.0-alpha.26) (2026-11-28)


### Bug Fixes

* retry job commands only when the server did not apply them ([#247](https://github.com/camunda/orchestration-cluster-api-go/issues/247)) ([3377ac5](https://github.com/camunda/orchestration-cluster-api-go/commit/3377ac57da901b0dd568975f4fbaf3d567ea7895)), closes [#246](https://github.com/camunda/orchestration-cluster-api-go/issues/246)

# [11.0.0-alpha.25](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.24...v11.0.0-alpha.25) (2026-11-27)


### Bug Fixes

* reset generated oneOf wrappers before decoding ([#243](https://github.com/camunda/orchestration-cluster-api-go/issues/243)) ([598b3b1](https://github.com/camunda/orchestration-cluster-api-go/commit/598b3b150d41b9db3fc803973530c0df34d9e026))

# [11.0.0-alpha.24](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.23...v11.0.0-alpha.24) (2026-11-26)


### Bug Fixes

* concurrent JobWorkers wait for in-flight FALCON probe ([#241](https://github.com/camunda/orchestration-cluster-api-go/issues/241)) ([0498e51](https://github.com/camunda/orchestration-cluster-api-go/commit/0498e51fca70863db3017cee86752860c2a34141)), closes [#240](https://github.com/camunda/orchestration-cluster-api-go/issues/240)

# [11.0.0-alpha.23](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.22...v11.0.0-alpha.23) (2026-11-25)


### Features

* add example coverage for createProbe, activateProbes, answerProbe ([#237](https://github.com/camunda/orchestration-cluster-api-go/issues/237)) ([74b8fc4](https://github.com/camunda/orchestration-cluster-api-go/commit/74b8fc49ee326ce0cf1a00711eaed20154f4c049)), closes [#233](https://github.com/camunda/orchestration-cluster-api-go/issues/233)

# [11.0.0-alpha.22](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.21...v11.0.0-alpha.22) (2026-11-25)


### Performance Improvements

* **worker:** event-driven slot wake-up and lighter REST ack hot path ([#235](https://github.com/camunda/orchestration-cluster-api-go/issues/235)) ([39594d7](https://github.com/camunda/orchestration-cluster-api-go/commit/39594d7effc8264c3bb34c3f7f72763f7851dbf5)), closes [#234](https://github.com/camunda/orchestration-cluster-api-go/issues/234)

# [11.0.0-alpha.21](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.20...v11.0.0-alpha.21) (2026-11-24)


### Features

* add example coverage for searchVariableHistory ([#231](https://github.com/camunda/orchestration-cluster-api-go/issues/231)) ([e5a2a35](https://github.com/camunda/orchestration-cluster-api-go/commit/e5a2a35994a3a76e1609c9bf865200e88bb71185))

# [11.0.0-alpha.20](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.19...v11.0.0-alpha.20) (2026-11-22)


### Bug Fixes

* keep x-clearable dates as time.Time and detect them in hook 09 ([#129](https://github.com/camunda/orchestration-cluster-api-go/issues/129)) ([d321976](https://github.com/camunda/orchestration-cluster-api-go/commit/d321976ced156c52923565ff246739563441d7ea)), closes [camunda/camunda#68710](https://github.com/camunda/camunda/issues/68710)

# [11.0.0-alpha.19](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.18...v11.0.0-alpha.19) (2026-11-21)


### Bug Fixes

* inject default tenant on suspend/resumeProcessDefinitions by id, derived from body shape ([#218](https://github.com/camunda/orchestration-cluster-api-go/issues/218)) ([12fb485](https://github.com/camunda/orchestration-cluster-api-go/commit/12fb4850d7adb376c9b62e92bbfafeb82a42ac02)), closes [#217](https://github.com/camunda/orchestration-cluster-api-go/issues/217) [#217](https://github.com/camunda/orchestration-cluster-api-go/issues/217)

# [11.0.0-alpha.18](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.17...v11.0.0-alpha.18) (2026-11-20)


### Features

* recycle job streams at a jittered max lifetime and on inactivity ([#215](https://github.com/camunda/orchestration-cluster-api-go/issues/215)) ([5501207](https://github.com/camunda/orchestration-cluster-api-go/commit/5501207d9bb1156bcc453fb1fdbab586640f29a5)), closes [#214](https://github.com/camunda/orchestration-cluster-api-go/issues/214)

# [11.0.0-alpha.17](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.16...v11.0.0-alpha.17) (2026-11-20)


### Features

* send the default tenant (<default> unless configured) on tenant-scoped commands ([#169](https://github.com/camunda/orchestration-cluster-api-go/issues/169)) ([da18278](https://github.com/camunda/orchestration-cluster-api-go/commit/da182783bf4adffa59aa492da33768c7f738f104)), closes [#168](https://github.com/camunda/orchestration-cluster-api-go/issues/168)

# [11.0.0-alpha.16](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.15...v11.0.0-alpha.16) (2026-11-20)


### Features

* back off the stream worker sidecar poll on empty results ([#213](https://github.com/camunda/orchestration-cluster-api-go/issues/213)) ([825df0f](https://github.com/camunda/orchestration-cluster-api-go/commit/825df0f54bc7c1d5e64e638d9808f8e7ed16f4fb)), closes [#212](https://github.com/camunda/orchestration-cluster-api-go/issues/212)

# [11.0.0-alpha.15](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.14...v11.0.0-alpha.15) (2026-11-19)


### Features

* send attributable User-Agent on REST, OAuth and gRPC ([#208](https://github.com/camunda/orchestration-cluster-api-go/issues/208)) ([aca7251](https://github.com/camunda/orchestration-cluster-api-go/commit/aca72510de7a0b966345f19f44d43550f03188fa)), closes [#207](https://github.com/camunda/orchestration-cluster-api-go/issues/207)

# [11.0.0-alpha.14](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.13...v11.0.0-alpha.14) (2026-11-17)


### Bug Fixes

* size the HTTP idle pool from job workers' in-flight capacity ([#197](https://github.com/camunda/orchestration-cluster-api-go/issues/197)) ([58ff322](https://github.com/camunda/orchestration-cluster-api-go/commit/58ff322058e6eabbf74d94d0bfd93dd8804ca9c1)), closes [#196](https://github.com/camunda/orchestration-cluster-api-go/issues/196)

# [11.0.0-alpha.13](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.12...v11.0.0-alpha.13) (2026-11-15)


### Bug Fixes

* adapt job result corrections to the ClearableDateTime shape ([#166](https://github.com/camunda/orchestration-cluster-api-go/issues/166)) ([6738313](https://github.com/camunda/orchestration-cluster-api-go/commit/6738313842ef8143154ecc317cf0ca329fce2920)), closes [#165](https://github.com/camunda/orchestration-cluster-api-go/issues/165)

# [11.0.0-alpha.12](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.11...v11.0.0-alpha.12) (2026-11-15)


### Bug Fixes

* **auth:** keep token-response content out of decoding errors ([#178](https://github.com/camunda/orchestration-cluster-api-go/issues/178)) ([73f9ce2](https://github.com/camunda/orchestration-cluster-api-go/commit/73f9ce27db965e7fb1c2ece856c5a963dcc34a55)), closes [#143](https://github.com/camunda/orchestration-cluster-api-go/issues/143) [#174](https://github.com/camunda/orchestration-cluster-api-go/issues/174)

# [11.0.0-alpha.11](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.10...v11.0.0-alpha.11) (2026-11-15)


### Bug Fixes

* **config:** render HTTPClient by type in Config formatting ([#177](https://github.com/camunda/orchestration-cluster-api-go/issues/177)) ([bfdb790](https://github.com/camunda/orchestration-cluster-api-go/commit/bfdb790eb9ab5fcfc23e94c1cde34f60272c602a)), closes [#171](https://github.com/camunda/orchestration-cluster-api-go/issues/171)

# [11.0.0-alpha.10](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.9...v11.0.0-alpha.10) (2026-11-15)


### Bug Fixes

* **auth:** stop echoing the token-endpoint response body in errors ([#143](https://github.com/camunda/orchestration-cluster-api-go/issues/143)) ([e93832c](https://github.com/camunda/orchestration-cluster-api-go/commit/e93832cffc46aae944d7120eebf492c96d993c93)), closes [camunda/sdk-infra#88](https://github.com/camunda/sdk-infra/issues/88)
* **auth:** write the oauth token cache atomically with owner-only permissions ([#145](https://github.com/camunda/orchestration-cluster-api-go/issues/145)) ([73c20aa](https://github.com/camunda/orchestration-cluster-api-go/commit/73c20aa53da38e2328a992f5d7c6671d6d36a010)), closes [camunda/sdk-infra#88](https://github.com/camunda/sdk-infra/issues/88)
* **diag:** drive environment snapshot redaction from ConfigSchema secrets ([#151](https://github.com/camunda/orchestration-cluster-api-go/issues/151)) ([05e8a7d](https://github.com/camunda/orchestration-cluster-api-go/commit/05e8a7d590065822abaac491b62bc76340c5f52a)), closes [#150](https://github.com/camunda/orchestration-cluster-api-go/issues/150) [#144](https://github.com/camunda/orchestration-cluster-api-go/issues/144)
* **job:** never return a nil map from RawVariables or CustomHeaders ([#152](https://github.com/camunda/orchestration-cluster-api-go/issues/152)) ([906d817](https://github.com/camunda/orchestration-cluster-api-go/commit/906d817103d21185bf6af249380e9eb717a38a57)), closes [#147](https://github.com/camunda/orchestration-cluster-api-go/issues/147)
* **worker:** recover a panicking job handler and fail the job ([#149](https://github.com/camunda/orchestration-cluster-api-go/issues/149)) ([9945420](https://github.com/camunda/orchestration-cluster-api-go/commit/9945420c426e5ac9325eee4ea8f7c07ac4611a03)), closes [camunda/sdk-infra#89](https://github.com/camunda/sdk-infra/issues/89) [camunda/sdk-infra#90](https://github.com/camunda/sdk-infra/issues/90)

# [11.0.0-alpha.9](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.8...v11.0.0-alpha.9) (2026-11-15)


### Bug Fixes

* **config:** redact credentials in Config and TLSConfig formatting ([#144](https://github.com/camunda/orchestration-cluster-api-go/issues/144)) ([39a6a35](https://github.com/camunda/orchestration-cluster-api-go/commit/39a6a35b1ffad796b496664f2201bc2b36423fb6)), closes [camunda/sdk-infra#88](https://github.com/camunda/sdk-infra/issues/88) [#v](https://github.com/camunda/orchestration-cluster-api-go/issues/v)

# [11.0.0-alpha.8](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.7...v11.0.0-alpha.8) (2026-11-14)


### Bug Fixes

* size the HTTP connection pool for job workers and allow user-supplied transports ([#163](https://github.com/camunda/orchestration-cluster-api-go/issues/163)) ([281a6cb](https://github.com/camunda/orchestration-cluster-api-go/commit/281a6cb394319cdb41a31274eb3f25976b5a93f7)), closes [#162](https://github.com/camunda/orchestration-cluster-api-go/issues/162)

# [11.0.0-alpha.7](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.6...v11.0.0-alpha.7) (2026-11-13)


### Bug Fixes

* **deps:** update grpc to v1.83.2 and clear dev tooling alerts ([#131](https://github.com/camunda/orchestration-cluster-api-go/issues/131)) ([c6c8552](https://github.com/camunda/orchestration-cluster-api-go/commit/c6c85524e4e8688a9973e16e168baa64ef543ba9))

# [11.0.0-alpha.6](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.5...v11.0.0-alpha.6) (2026-11-11)


### Bug Fixes

* ignore unknown fields when decoding response models ([#126](https://github.com/camunda/orchestration-cluster-api-go/issues/126)) ([190f456](https://github.com/camunda/orchestration-cluster-api-go/commit/190f4566c09c3d49fdfab0e4b183e865d924affe)), closes [#124](https://github.com/camunda/orchestration-cluster-api-go/issues/124)

# [11.0.0-alpha.5](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.4...v11.0.0-alpha.5) (2026-11-09)


### Features

* send job results from job workers ([#122](https://github.com/camunda/orchestration-cluster-api-go/issues/122)) ([93d8025](https://github.com/camunda/orchestration-cluster-api-go/commit/93d802517be5bb5af5892523c5a066efb54a98f7))

# [11.0.0-alpha.4](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.3...v11.0.0-alpha.4) (2026-11-04)


### Features

* support lookupUserTask and typed expression tenantId ([#119](https://github.com/camunda/orchestration-cluster-api-go/issues/119)) ([3a1bfe8](https://github.com/camunda/orchestration-cluster-api-go/commit/3a1bfe8d43c93fdcf75d4e5465e61c4c244e57c3)), closes [camunda/camunda#67949](https://github.com/camunda/camunda/issues/67949)

# [11.0.0-alpha.3](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.2...v11.0.0-alpha.3) (2026-11-03)


### Bug Fixes

* **deps:** update module golang.org/x/net to v0.62.0 [security] ([#97](https://github.com/camunda/orchestration-cluster-api-go/issues/97)) ([bc08021](https://github.com/camunda/orchestration-cluster-api-go/commit/bc080211e48a1bafbb5bfe87dd4f059eec4b6877))

# [11.0.0-alpha.2](https://github.com/camunda/orchestration-cluster-api-go/compare/v11.0.0-alpha.1...v11.0.0-alpha.2) (2026-11-02)


### Bug Fixes

* **deps:** update module golang.org/x/text to v0.41.0 [security] ([#98](https://github.com/camunda/orchestration-cluster-api-go/issues/98)) ([83e0ca3](https://github.com/camunda/orchestration-cluster-api-go/commit/83e0ca31ab46cceacfd34974ad93943fd5903aa3))
