# Changelog

## [1.20.0](https://github.com/withcoral/coral/compare/v1.19.0...v1.20.0) (2026-12-29)


### Features

* **auth:** allow first-owner claim to promote a directory-provisioned member ([#4130](https://github.com/withcoral/coral/issues/4130)) ([2e0a5fc](https://github.com/withcoral/coral/commit/2e0a5fca795c22cc37ab657feaf3a7c525ffbd7f))
* **auth:** serve SCIM 2.0 PATCH /Users/{id} and enable SCIM provisioning ([#4125](https://github.com/withcoral/coral/issues/4125)) ([f664971](https://github.com/withcoral/coral/commit/f6649715f35808d339c2e124ce560f299d2c1766))
* **chart:** accept built-in sign-in and lead the docs with Built-in Sign-in ([#4055](https://github.com/withcoral/coral/issues/4055)) ([53169a4](https://github.com/withcoral/coral/commit/53169a43cdc612bb8c372bd95fe892355511ee60))
* **history:** expire inactive task and standalone run history after 30 days ([#4083](https://github.com/withcoral/coral/issues/4083)) ([7f3cc4f](https://github.com/withcoral/coral/commit/7f3cc4f8dd6551c464a3dfd1caaf4b5f8ed22929))
* **providers:** support upstream MCP protocol 2026-07-28 ([#4085](https://github.com/withcoral/coral/issues/4085)) ([d564886](https://github.com/withcoral/coral/commit/d564886ef5058beecea6f6e9f98c87cf4aa85571))
* **release:** push each release to both AWS Marketplace listings in one run ([#4065](https://github.com/withcoral/coral/issues/4065)) ([f0d53ef](https://github.com/withcoral/coral/commit/f0d53eff00405e6607269e3248780a9643aaa20f))
* **release:** sign the tested Helm chart and images as one Coral release ([#4043](https://github.com/withcoral/coral/issues/4043)) ([f77c08a](https://github.com/withcoral/coral/commit/f77c08a975549e4819d2c67ed55e6d1a01df9508))
* **search:** raise coral.search paths cap to 32 ([#4098](https://github.com/withcoral/coral/issues/4098)) ([446d221](https://github.com/withcoral/coral/commit/446d22122aeffa8bb13481ff542b0aa71a4ab840))
* **ui:** merge Appearance and Notifications into one Preferences page ([#4063](https://github.com/withcoral/coral/issues/4063)) ([f0a8ffb](https://github.com/withcoral/coral/commit/f0a8ffb766436f4d304093bb186923cb32a17e10))
* **ui:** open the organization's menu from the top of the sidebar in Cloud ([#4064](https://github.com/withcoral/coral/issues/4064)) ([082f59c](https://github.com/withcoral/coral/commit/082f59c3178d79ff07d747f74b85fdeb4a957c55))


### Bug Fixes

* **auth:** protect the last Organization Owner from unjoined invitation removal ([#4076](https://github.com/withcoral/coral/issues/4076)) ([eed8840](https://github.com/withcoral/coral/commit/eed884085c1f8916c1b58dd1170b930c9326701d))
* **auth:** refuse removed Members under invite-only admission ([#4077](https://github.com/withcoral/coral/issues/4077)) ([1b432e2](https://github.com/withcoral/coral/commit/1b432e2dc6fb89c239f8e398ac1870d7d556dfcc))
* **mcp:** accept up to 200-char exec goal and intent during rolling-upgrade transition ([#4097](https://github.com/withcoral/coral/issues/4097)) ([54be27d](https://github.com/withcoral/coral/commit/54be27de9d4276b1bc9bfc4f3298a322ccf783e1))
* **mcp:** return a Tool's description from the exec example's paths read ([#4117](https://github.com/withcoral/coral/issues/4117)) ([aa30b76](https://github.com/withcoral/coral/commit/aa30b76f35937a59006c94c4a342e3406fd45136))
* **providers:** preserve discovered MCP OAuth metadata on current configuration edits ([#4061](https://github.com/withcoral/coral/issues/4061)) ([6f28db6](https://github.com/withcoral/coral/commit/6f28db6e703ee7e9f53bc5689b617437da1afe1d))
* **recipes:** add Chat app setup requirement to Google Chat MCP ([#4071](https://github.com/withcoral/coral/issues/4071)) ([de57b7e](https://github.com/withcoral/coral/commit/de57b7ee6eea086c0ef58dbec2a4071d7a21a926)), closes [#3709](https://github.com/withcoral/coral/issues/3709)
* **run:** expose upstream status and preview on V8 ToolError ([#4091](https://github.com/withcoral/coral/issues/4091)) ([d6e2124](https://github.com/withcoral/coral/commit/d6e2124a6f5a22e671d74d5a5ab20f78a1fc56c1))
* **ui:** show the required OAuth agent setting for Google Workspace MCP ([#4092](https://github.com/withcoral/coral/issues/4092)) ([8f9b985](https://github.com/withcoral/coral/commit/8f9b9850d3b141bfe02d3eea1d42bbb0225780b2))
* **ui:** tighten and standardize user-facing copy ([#4100](https://github.com/withcoral/coral/issues/4100)) ([27d9553](https://github.com/withcoral/coral/commit/27d95535dedf3c7c47a0ba993798e4d7dbbb11c8))
* **ui:** use Add member copy when pre-adding identity provider members ([#3876](https://github.com/withcoral/coral/issues/3876)) ([10de07e](https://github.com/withcoral/coral/commit/10de07ed91ff0da74c0d2755bbafb0e7b24e55e2))


### Performance Improvements

* **search:** share policy, provider and tool reads within a search request ([#4101](https://github.com/withcoral/coral/issues/4101)) ([c4b091a](https://github.com/withcoral/coral/commit/c4b091a3a82043b914ee96552437429236421d27))

## [1.19.0](https://github.com/withcoral/coral/compare/v1.18.1...v1.19.0) (2026-12-18)


### Features

* **auth:** separate Directory identifiers from sign-in identifiers ([#3979](https://github.com/withcoral/coral/issues/3979)) ([fa868e3](https://github.com/withcoral/coral/commit/fa868e3bb07fbbf0cb97a6cc5775ee9a454dd781))
* ship a dedicated Run Executor image and harden Coral and web containers ([#4035](https://github.com/withcoral/coral/issues/4035)) ([42a34c7](https://github.com/withcoral/coral/commit/42a34c7d904f79c8e66484545a26339e6bb94040))
* **ui:** let workspace owners archive from your workspaces, and fit many workspaces in the menu ([#4039](https://github.com/withcoral/coral/issues/4039)) ([935c429](https://github.com/withcoral/coral/commit/935c429b6feb5932721694b7d257f8c7a5c10297))


### Bug Fixes

* **chart:** name the Enterprise listing's service account, not an AWS placeholder ([#4058](https://github.com/withcoral/coral/issues/4058)) ([85ff5cd](https://github.com/withcoral/coral/commit/85ff5cd8334e32edadc2aae46cbd764fb1ad6c0e))
* **providers:** close setup consent on publication and notify OAuth status changes ([#4046](https://github.com/withcoral/coral/issues/4046)) ([a37faf0](https://github.com/withcoral/coral/commit/a37faf066371f8620149cf85ad42825a02746c5d))
* **ui:** clarify password changes, resets and organization member removal ([#3980](https://github.com/withcoral/coral/issues/3980)) ([3e08c29](https://github.com/withcoral/coral/commit/3e08c29e057fb3f29163be2b6bed6a71822173fb))

## [1.18.1](https://github.com/withcoral/coral/compare/v1.18.0...v1.18.1) (2026-12-18)


### Bug Fixes

* **chart:** find the sign-in picker in Reef 1.17.0, so the upgrade check can pass ([2dd1dd2](https://github.com/withcoral/coral/commit/2dd1dd2cf5a1bb9e3eaa7a7c544f3ed8d01cae05))

## [1.18.0](https://github.com/withcoral/coral/compare/v1.17.0...v1.18.0) (2026-12-18)


### Features

* **auth:** accept built-in sign-in in every build ([#3955](https://github.com/withcoral/coral/issues/3955)) ([f07b0c6](https://github.com/withcoral/coral/commit/f07b0c65a27fa2574e9254837b3d33dc9ea7b495))
* **auth:** serve the page behind a Credential Link ([#3830](https://github.com/withcoral/coral/issues/3830)) ([0834333](https://github.com/withcoral/coral/commit/0834333898cd0eb96d3fea8b2b2b3df3dd96eed2))
* **auth:** serve the page that joins a user with their password ([#3872](https://github.com/withcoral/coral/issues/3872)) ([166775b](https://github.com/withcoral/coral/commit/166775b4514dd125e139c8c202722cd784b3f87d))
* **chart:** add AWS Marketplace overlays for the Community and Enterprise listings ([#4015](https://github.com/withcoral/coral/issues/4015)) ([6f1409b](https://github.com/withcoral/coral/commit/6f1409b1ce6a3515a548832a26cb238ee32adea7)), closes [#3994](https://github.com/withcoral/coral/issues/3994)
* **chart:** let an install bring its own service account ([#4002](https://github.com/withcoral/coral/issues/4002)) ([4bac449](https://github.com/withcoral/coral/commit/4bac449290624d81aea0c7a8349b4a8d0b79726d))
* **chart:** turn on the License Manager check from the Enterprise listing ([#4032](https://github.com/withcoral/coral/issues/4032)) ([23df2f6](https://github.com/withcoral/coral/commit/23df2f6368dc132faeadf1eb43c8f0e9a87c54de))
* **desktop:** show native notifications for approvals and account connections ([#3921](https://github.com/withcoral/coral/issues/3921)) ([1fa63ca](https://github.com/withcoral/coral/commit/1fa63caaa327d5cdf4e7dbd2408a504c4001d972))
* **license:** name the AWS Marketplace Agreement and its end when the check passes ([#4031](https://github.com/withcoral/coral/issues/4031)) ([181d76b](https://github.com/withcoral/coral/commit/181d76bb776d169fe2df2dbcfd3191aaabd484ed))
* **license:** recheck the AWS Marketplace Agreement every hour ([#4030](https://github.com/withcoral/coral/issues/4030)) ([0a554eb](https://github.com/withcoral/coral/commit/0a554ebe903fef3cfcb1efc351ce21ead975707d))
* **license:** set the Edition from an AWS Marketplace Agreement ([#4022](https://github.com/withcoral/coral/issues/4022)) ([2852c97](https://github.com/withcoral/coral/commit/2852c97dfff6a3f62249da757bd97e4655c83501))
* **notifications:** give Reef safe Required Action summaries ([#3919](https://github.com/withcoral/coral/issues/3919)) ([4072e0d](https://github.com/withcoral/coral/commit/4072e0dde110bb1c7c52ad7645a19bd23ef2b6cd))
* **notifications:** hold a User's own request before its Web Push ([#3986](https://github.com/withcoral/coral/issues/3986)) ([9d3f9f1](https://github.com/withcoral/coral/commit/9d3f9f1d65deef82733e9d2a008aa1446ceab7a6))
* **notifications:** register browsers for Web Push ([#3939](https://github.com/withcoral/coral/issues/3939)) ([0426321](https://github.com/withcoral/coral/commit/04263217748d6e67f2e371da7c7e58777f572a04))
* **notifications:** retry a failed Web Push, close stale notifications, and read the queue on its own signal ([#4001](https://github.com/withcoral/coral/issues/4001)) ([20425e2](https://github.com/withcoral/coral/commit/20425e20f37a789ac8ff0b3c3ba57394407c7fe9))
* **notifications:** send Agent approval requests to browsers by Web Push ([#3965](https://github.com/withcoral/coral/issues/3965)) ([bb7e0a4](https://github.com/withcoral/coral/commit/bb7e0a4f99b07ff42f2b571426168a3444821033))
* **notifications:** stream the local Owner’s current requests through Reef ([#3920](https://github.com/withcoral/coral/issues/3920)) ([ae57b34](https://github.com/withcoral/coral/commit/ae57b3482a0b426397f3d4de83a0f4ebd3df4b62))
* **release:** release each stable Coral to AWS Marketplace ([#4023](https://github.com/withcoral/coral/issues/4023)) ([a3b5035](https://github.com/withcoral/coral/commit/a3b50352a074a949853de26edaed0a6c131e5ef1))
* **search:** bound &gt;512-token Provider Tool index text and update ADR 0035 ([#3847](https://github.com/withcoral/coral/issues/3847)) ([4bbf0fc](https://github.com/withcoral/coral/commit/4bbf0fc5ceaa1150659cf5cdf24a949c2dcb5da3))
* **ui:** add full-width segmented controls with inline label details ([#4026](https://github.com/withcoral/coral/issues/4026)) ([8afcc6a](https://github.com/withcoral/coral/commit/8afcc6a15afcb3361750d2d9d681cc487afb1e9a))
* **ui:** add the profile page for Built-in Sign-in ([#3938](https://github.com/withcoral/coral/issues/3938)) ([c0e2c52](https://github.com/withcoral/coral/commit/c0e2c525879b6b66a9b5a61bfca85b8d3b0a6bcb))
* **ui:** always show the Activity timeline marks ([#3855](https://github.com/withcoral/coral/issues/3855)) ([190b51d](https://github.com/withcoral/coral/commit/190b51d5e500fc66513c874c1f3b433387b3ee6b))
* **ui:** bring appearance and notifications together in Preferences ([#4025](https://github.com/withcoral/coral/issues/4025)) ([1f2fe1f](https://github.com/withcoral/coral/commit/1f2fe1fdb6c94019de6e87b7ef82a2fb1e8d5826))
* **ui:** give settings pages one header, and split Appearance from Notifications ([#4038](https://github.com/withcoral/coral/issues/4038)) ([74a6a42](https://github.com/withcoral/coral/commit/74a6a42f62e38078c3bd169e39725690b87bc07f))
* **ui:** highlight Activity timeline rows with a quiet green fill ([#3891](https://github.com/withcoral/coral/issues/3891)) ([6a8ae54](https://github.com/withcoral/coral/commit/6a8ae547906a5a00abacdaa584f7ba56d4897b45))
* **ui:** install Coral as a Home Screen web app and offer notifications once ([#4019](https://github.com/withcoral/coral/issues/4019)) ([e326289](https://github.com/withcoral/coral/commit/e32628947e33865f43d3159266ecddf086126dbd))
* **ui:** invite people from outside the organization when adding workspace members ([#4027](https://github.com/withcoral/coral/issues/4027)) ([d4f89eb](https://github.com/withcoral/coral/commit/d4f89eb1f7f5be88d5377dcd04d9e625b1022a95))
* **ui:** make a new credential link and change an email on the members page ([#3899](https://github.com/withcoral/coral/issues/3899)) ([9102309](https://github.com/withcoral/coral/commit/9102309a59371b0ba77b56d0041e2370f8dbeed4))
* **ui:** manage browser notifications in Settings ([#3941](https://github.com/withcoral/coral/issues/3941)) ([93251a8](https://github.com/withcoral/coral/commit/93251a8569d250ed4fdad866c65e55ffffce0cdb))
* **ui:** name the organization at the top of the sidebar in Cloud ([#4037](https://github.com/withcoral/coral/issues/4037)) ([8d19bed](https://github.com/withcoral/coral/commit/8d19bed8020d485ba8d4957f6679634b031d1c09))
* **ui:** pretty-print programs in the source pane with Prettier ([#3951](https://github.com/withcoral/coral/issues/3951)) ([ee2eb22](https://github.com/withcoral/coral/commit/ee2eb22947b8293e69d723d1c42f09f351a5d8c2))
* **ui:** pretty-print saved tool source like programs ([ab67016](https://github.com/withcoral/coral/commit/ab6701607b628f20aa2429732a89009dd7868455))
* **ui:** redesign the Billing & Usage page ([#3985](https://github.com/withcoral/coral/issues/3985)) ([734f136](https://github.com/withcoral/coral/commit/734f13640a8a9c211449f839e0a76a77d55fd3f3))
* **ui:** send a test notification to this browser ([#3944](https://github.com/withcoral/coral/issues/3944)) ([d30a08a](https://github.com/withcoral/coral/commit/d30a08aa533d6997f48109a555432426c75efb74))
* **ui:** show pending approvals as cards with the review in a drawer ([ef41548](https://github.com/withcoral/coral/commit/ef41548f850f5bd7a5e12061ead3932b8f89e8c2))
* **ui:** show the picked Activity record at once, without a slide ([df8890b](https://github.com/withcoral/coral/commit/df8890bc31303067df97ae8ec3deca8f3d9a2ad1))
* **ui:** show the Tools rail at once and stream each provider's tools ([4b43182](https://github.com/withcoral/coral/commit/4b43182728f84b4e554177c13335f21591844f7b))
* **ui:** sort and filter members, workspaces, and agents ([#3962](https://github.com/withcoral/coral/issues/3962)) ([905270d](https://github.com/withcoral/coral/commit/905270d2850e89a2ace5733bfc2007f92e31c092))
* **ui:** widen the content beside a panel to 560px ([#3958](https://github.com/withcoral/coral/issues/3958)) ([fab7dd6](https://github.com/withcoral/coral/commit/fab7dd64fa271f3b594dce3f88ba3f0dc93f468c))
* use runtime grants and render Cloud billing offers in Reef ([#3983](https://github.com/withcoral/coral/issues/3983)) ([9a23bf5](https://github.com/withcoral/coral/commit/9a23bf56040bea04f2eecc7c3eb4eb4a9a31f5c0))


### Bug Fixes

* **agent:** prevent nested sub-agent calls ([e2a17be](https://github.com/withcoral/coral/commit/e2a17be2ab89ca6c86f78f158b0cc303f5add89b))
* align Built-in invite mode, OAuth loopback checks, error facts, and Run clock injection ([a8f459c](https://github.com/withcoral/coral/commit/a8f459cdcddb65dcb8ac07b5e398b9d205c1496b))
* **auth:** return full Credential Link URLs and add Built-in Sign-in Reel journey ([#3978](https://github.com/withcoral/coral/issues/3978)) ([0178ec7](https://github.com/withcoral/coral/commit/0178ec704105aa2b5abe4fffd7bd461c1df6d489))
* **chart:** keep Coral pods off arm64 nodes ([#3950](https://github.com/withcoral/coral/issues/3950)) ([e413f2e](https://github.com/withcoral/coral/commit/e413f2e1adaf4fbcd1d99e3b47b72289da0b9001))
* **images:** drop npm from coral-web, and fail releases on fixable critical findings ([#4009](https://github.com/withcoral/coral/issues/4009)) ([78f6232](https://github.com/withcoral/coral/commit/78f6232c464d7a34fc0e1914c986ce1ff6fc67b2))
* lower Cloud monthly overage limit floor to $0 and clarify copy ([#3961](https://github.com/withcoral/coral/issues/3961)) ([285dc53](https://github.com/withcoral/coral/commit/285dc53cee1995a783bf44c5b75a83b072ea909b))
* **notifications:** end Web Push subscriptions after access loss or inactivity ([#3940](https://github.com/withcoral/coral/issues/3940)) ([24ba36a](https://github.com/withcoral/coral/commit/24ba36a3d643ebbf8e6293cfdd131d89762b3fc5))
* **providers:** continue MCP issuer discovery after a redirect ([#4014](https://github.com/withcoral/coral/issues/4014)) ([e438a9f](https://github.com/withcoral/coral/commit/e438a9f8e6668ded80eae70600fe7aaabd3f2301))
* **recipes:** list PostHog's reads and writes as separate tools ([#3987](https://github.com/withcoral/coral/issues/3987)) ([491bcab](https://github.com/withcoral/coral/commit/491bcab312dd6aed00f3b15d65f5ba5250140699)), closes [#3724](https://github.com/withcoral/coral/issues/3724)
* **run:** finish a Tool call made during the Shutdown Drain on the next Coral Instance ([#3894](https://github.com/withcoral/coral/issues/3894)) ([400d34a](https://github.com/withcoral/coral/commit/400d34a2b1a34058925ff158065fe4dddc553da7))
* **ui:** align Preferences text sizes and use the theme colour for the notification icon ([#4028](https://github.com/withcoral/coral/issues/4028)) ([d07c194](https://github.com/withcoral/coral/commit/d07c194b0967e84475c67ecfc0af58a5060ef44a))
* **ui:** avoid 500 spans and error logs on client disconnects ([#3953](https://github.com/withcoral/coral/issues/3953)) ([61df861](https://github.com/withcoral/coral/commit/61df861aea76675993cc6e7fc7f8dd80fdcdafda))
* **ui:** compare billing plans by period below usage ([#4033](https://github.com/withcoral/coral/issues/4033)) ([696beae](https://github.com/withcoral/coral/commit/696beae6e71acdf54cc6bb01c53a15848496eee7))
* **ui:** distinguish usage resets from subscription renewals ([#4016](https://github.com/withcoral/coral/issues/4016)) ([f83e876](https://github.com/withcoral/coral/commit/f83e8768c9625455038ba48e17bb3f1ce20284f9))
* **ui:** explain Coral GitHub App installation in the GitHub recipes ([#3960](https://github.com/withcoral/coral/issues/3960)) ([16f85f2](https://github.com/withcoral/coral/commit/16f85f2ebf19b9ea50baa2078f33160ebae86d48))
* **ui:** keep long timeline bars drawn at the deepest zoom ([e0af43c](https://github.com/withcoral/coral/commit/e0af43c3a6b4174da75566e80d4e2cf88da57f31))
* **ui:** keep row clicks at the foot of a sideways-scrolling table ([dece96d](https://github.com/withcoral/coral/commit/dece96d243681c91309e9e6be84f31906c27b5ce))
* **ui:** keep the waiting hatch the same at every timeline zoom ([40d80b3](https://github.com/withcoral/coral/commit/40d80b37d6c39df7ce6cf4a49e84ad5052de5c47))
* **ui:** mark disabled organization members in Add members ([#4036](https://github.com/withcoral/coral/issues/4036)) ([8a75ce0](https://github.com/withcoral/coral/commit/8a75ce08b6a54812e4be362f41eab9c4700f7186))
* **ui:** open the request from a Chrome notification on macOS, count waiting requests on the Dock icon, and format every program by default ([#4017](https://github.com/withcoral/coral/issues/4017)) ([3aa90a2](https://github.com/withcoral/coral/commit/3aa90a2ea4940f07cb38473e29b975680e61fabb))
* **ui:** show accepted Cloud organization invitations as Active ([#4007](https://github.com/withcoral/coral/issues/4007)) ([539d753](https://github.com/withcoral/coral/commit/539d75361888337873869da9ae3b42b9b4c4b735))


### Performance Improvements

* **activity:** batch task summary and tool path reads and parallelize trace expansion ([fa1de29](https://github.com/withcoral/coral/commit/fa1de29ea718dc905ba45856bbcddd111ffa25aa))

## [1.17.0](https://github.com/withcoral/coral/compare/v1.16.0...v1.17.0) (2026-12-11)


### Features

* **activity:** filter task history by intent ([#3812](https://github.com/withcoral/coral/issues/3812)) ([1ac7d94](https://github.com/withcoral/coral/commit/1ac7d94ed0e2d7f0003c87d8d6aecc1291e60f58))
* **chart:** support SAML sign-in and local Run Executors ([#3873](https://github.com/withcoral/coral/issues/3873)) ([fc8a468](https://github.com/withcoral/coral/commit/fc8a468ccb23b9a9f6366e4f783c6bc091f3e541))
* **ui:** add managed-service Billing & Usage, paused banner, and Delete organization ([#3852](https://github.com/withcoral/coral/issues/3852)) ([2608466](https://github.com/withcoral/coral/commit/260846619a07df1c94bb7ad37569d7045bf0434e))
* **ui:** filter Activity tasks by intent ([#3823](https://github.com/withcoral/coral/issues/3823)) ([1b5454e](https://github.com/withcoral/coral/commit/1b5454ec75e6dd854740cc37cfb8b11ddba630a3))


### Bug Fixes

* **ui:** clear macOS window controls in the Waterfall ([#3848](https://github.com/withcoral/coral/issues/3848)) ([27c2f1e](https://github.com/withcoral/coral/commit/27c2f1e0fc6321c90dc7052d4b22d80737da504a))
* **ui:** remove redundant Activity row icons ([8a8ab3b](https://github.com/withcoral/coral/commit/8a8ab3b6b2f505b741d332e2694a66415db23911))

## [1.16.0](https://github.com/withcoral/coral/compare/v1.15.5...v1.16.0) (2026-12-10)


### Features

* **auth:** print sign-in mode at start and refuse reverting to built-in ([#3828](https://github.com/withcoral/coral/issues/3828)) ([15dcc79](https://github.com/withcoral/coral/commit/15dcc79fc6b008deded1a05ef021067d81b85078))
* **chart:** add runtimeClassName, single-host HTTPRoutes, and lifecycle Service ([#3833](https://github.com/withcoral/coral/issues/3833)) ([1cc431a](https://github.com/withcoral/coral/commit/1cc431a97906e735d9fb8db06cb67d055d4b42ee))
* **enterprise:** gate Enterprise Features individually and configure [cloud] ([#3821](https://github.com/withcoral/coral/issues/3821)) ([e975085](https://github.com/withcoral/coral/commit/e9750856e18b9fdb274a4764c953a595676099a5))


### Bug Fixes

* **chart:** keep a stopping web pod serving while the load balancer moves off it ([#3799](https://github.com/withcoral/coral/issues/3799)) ([baa3f9a](https://github.com/withcoral/coral/commit/baa3f9a2f6af297dd7f59de3b1de7f8e7540f4e2))
* **docs:** say the Kubernetes deployment needs Postgres in the self-host overview ([#3851](https://github.com/withcoral/coral/issues/3851)) ([e19e84c](https://github.com/withcoral/coral/commit/e19e84c1c56cf2b73a426e682c90204d6949a589))
* **docs:** say the Kubernetes guide needs Postgres ([#3849](https://github.com/withcoral/coral/issues/3849)) ([2cffdc7](https://github.com/withcoral/coral/commit/2cffdc7f2af663667ef2eb1a5eafe9db48682614))
* **providers:** read the Oura OpenAPI document at version 1.43 ([#3772](https://github.com/withcoral/coral/issues/3772)) ([7dcfada](https://github.com/withcoral/coral/commit/7dcfada6a6723491306ca1246a9b18e2ec4c6f5e))
* **providers:** sign US organizations in to Fullstory through the global URL ([#3771](https://github.com/withcoral/coral/issues/3771)) ([487979e](https://github.com/withcoral/coral/commit/487979e61b4507e270672c2295f3603b9d36bc04))
* **recipes:** add the WorkOS logo ([#3800](https://github.com/withcoral/coral/issues/3800)) ([d848d63](https://github.com/withcoral/coral/commit/d848d6306d69780ebd9e092365f0df917bae4b34))
* **recipes:** connect LaunchDarkly to its current MCP URL ([#3775](https://github.com/withcoral/coral/issues/3775)) ([d9d9a97](https://github.com/withcoral/coral/commit/d9d9a975a47ffb4b4843e21de7000a45be8061d0)), closes [#3725](https://github.com/withcoral/coral/issues/3725)
* **recipes:** make sign-in the default for Zendesk ([#3774](https://github.com/withcoral/coral/issues/3774)) ([17a0ef2](https://github.com/withcoral/coral/commit/17a0ef2d2ca48fc9fbd3d778d9648cc1a0eaa681)), closes [#3710](https://github.com/withcoral/coral/issues/3710)
* **recipes:** move Microsoft Entra to the IT Admins MCP endpoint ([#3777](https://github.com/withcoral/coral/issues/3777)) ([eed9667](https://github.com/withcoral/coral/commit/eed9667230065dafd9de8642d760f16eb75f39e9)), closes [#3712](https://github.com/withcoral/coral/issues/3712)
* **recipes:** request the Fabric IQ V2 toolset for Power BI ([#3776](https://github.com/withcoral/coral/issues/3776)) ([18b69ea](https://github.com/withcoral/coral/commit/18b69ea08bc2774710e8ef76a738000a3b47ec79)), closes [#3741](https://github.com/withcoral/coral/issues/3741)
* **recipes:** send Buildkite API tokens to its /direct endpoint ([#3778](https://github.com/withcoral/coral/issues/3778)) ([d19b399](https://github.com/withcoral/coral/commit/d19b399a91032a6839fb37790f6a7c8dc638cae2)), closes [#3734](https://github.com/withcoral/coral/issues/3734)
* **ui:** guide onboarding agents through exec ([54e32c1](https://github.com/withcoral/coral/commit/54e32c1a12be8ecd32174d886389fb3bd653aae8))
* **ui:** use magnifier icons for Activity zoom ([b88abcb](https://github.com/withcoral/coral/commit/b88abcb9a0b31a0115da691f80e36df5548b7ce8))

## [1.15.5](https://github.com/withcoral/coral/compare/v1.15.4...v1.15.5) (2026-12-08)


### Bug Fixes

* **chart:** publish releases while the EKS gate only reports ([#3794](https://github.com/withcoral/coral/issues/3794)) ([ad1aaf2](https://github.com/withcoral/coral/commit/ad1aaf2dab8a163fa62ca29641745ff28b43d32e))

## [1.15.4](https://github.com/withcoral/coral/compare/v1.15.3...v1.15.4) (2026-12-08)


### Bug Fixes

* **docs:** give the ALB a health check path in the Kubernetes guide ([#3792](https://github.com/withcoral/coral/issues/3792)) ([ff3c328](https://github.com/withcoral/coral/commit/ff3c328a49b275832af962ed2448e252c07a4382))

## [1.15.3](https://github.com/withcoral/coral/compare/v1.15.2...v1.15.3) (2026-12-08)


### Bug Fixes

* **chart:** wait for the EKS gate's ALB before testing through it ([#3790](https://github.com/withcoral/coral/issues/3790)) ([85cf463](https://github.com/withcoral/coral/commit/85cf4632856c713a9e88a7a29f9737be78ea580f))

## [1.15.2](https://github.com/withcoral/coral/compare/v1.15.1...v1.15.2) (2026-12-08)


### Bug Fixes

* **chart:** let the RDS admin keep the EKS gate's database ([#3787](https://github.com/withcoral/coral/issues/3787)) ([bc1876f](https://github.com/withcoral/coral/commit/bc1876f7ee5540adfaef1929cda6759cece67871))

## [1.15.1](https://github.com/withcoral/coral/compare/v1.15.0...v1.15.1) (2026-12-08)


### Bug Fixes

* **chart:** let the EKS gate make its database on RDS ([#3784](https://github.com/withcoral/coral/issues/3784)) ([4960d53](https://github.com/withcoral/coral/commit/4960d532a816e3bee21f433da00b8c1db25fb62c))

## [1.15.0](https://github.com/withcoral/coral/compare/v1.14.0...v1.15.0) (2026-12-08)


### Features

* **auth:** add invited IdP admission and outbound directory hook ([#3736](https://github.com/withcoral/coral/issues/3736)) ([b9c386f](https://github.com/withcoral/coral/commit/b9c386f3dc2636a134feb61cb9515dc3241b17bc))
* **ui:** add an interactive activity timeline ([#3616](https://github.com/withcoral/coral/issues/3616)) ([068e4c5](https://github.com/withcoral/coral/commit/068e4c5de9b6813f8e622acb4e96f6828aaae36b))
* **ui:** find and step through matches in a task ([#3705](https://github.com/withcoral/coral/issues/3705)) ([9ae914a](https://github.com/withcoral/coral/commit/9ae914a50573fe211abfb16b415cb03c344034c0))
* **ui:** integrate macOS window controls and frosted split shell ([#3728](https://github.com/withcoral/coral/issues/3728)) ([bbd2f26](https://github.com/withcoral/coral/commit/bbd2f2608c1de13d9d0cb2c937507688a7729408))
* **ui:** remove manual Disable and Enable actions from Members page ([#3721](https://github.com/withcoral/coral/issues/3721)) ([e14423f](https://github.com/withcoral/coral/commit/e14423fd21fac7d0507de8c354b2320d3e3c45f1))
* **ui:** show a task's activity in a stacked drawer ([#3729](https://github.com/withcoral/coral/issues/3729)) ([0e72efa](https://github.com/withcoral/coral/commit/0e72efafce6e12fa79cc07774372c655590470f6))
* **ui:** show unaccepted members and invite people on Members page ([#3732](https://github.com/withcoral/coral/issues/3732)) ([287b3ab](https://github.com/withcoral/coral/commit/287b3abb37acf6ef6326d96e91070721ff3f5ee1))


### Bug Fixes

* **auth:** guard Sign-in Credential users from unjoined email auto-bind and removal ([#3676](https://github.com/withcoral/coral/issues/3676)) ([06d6405](https://github.com/withcoral/coral/commit/06d64052eabce7c1bab311ace86094c6e0359c96))
* **chart:** accept only HTTP/1.1 on the Envoy health port ([#3757](https://github.com/withcoral/coral/issues/3757)) ([43c7e99](https://github.com/withcoral/coral/commit/43c7e995a5599a79739fbe26d55b2a0ae28dc71c))
* **provider:** commit setup publication on Coral instead of client auto-submit ([#3702](https://github.com/withcoral/coral/issues/3702)) ([8cbd009](https://github.com/withcoral/coral/commit/8cbd0090cdfb7dd83879e43c14e1717e1a700edb))

## [1.14.0](https://github.com/withcoral/coral/compare/v1.13.1...v1.14.0) (2026-12-03)


### Features

* **activity:** expose trace_id and Sub-agent Turn provenance on ActivityService ([#3691](https://github.com/withcoral/coral/issues/3691)) ([44591ef](https://github.com/withcoral/coral/commit/44591ef3c3c2086b2004a4fccdb7e0cd7c2e35dc))
* **auth:** add upstream identity sync and Organization Owner recovery ([#3652](https://github.com/withcoral/coral/issues/3652)) ([03a83d8](https://github.com/withcoral/coral/commit/03a83d8752abd79addd57e7fd61892a892a0d95c))
* **auth:** provision initial General workspace for bootstrap owner ([#3651](https://github.com/withcoral/coral/issues/3651)) ([1edfde2](https://github.com/withcoral/coral/commit/1edfde22462ecb3c77835f38c2bbaf96326a4f88)), closes [#3617](https://github.com/withcoral/coral/issues/3617)
* **auth:** sign in with SAML in the Enterprise Edition ([#3653](https://github.com/withcoral/coral/issues/3653)) ([93281bf](https://github.com/withcoral/coral/commit/93281bf760b12c1efbf8fe52466f163451e24d36))
* **chart:** send telemetry from coral and Reef to the customer's Collector ([#3640](https://github.com/withcoral/coral/issues/3640)) ([669604c](https://github.com/withcoral/coral/commit/669604c938f2dcfdf15269ff84fac6ff0813e17b))
* **config:** add [outbound] attribution_headers setting and docs ([#3690](https://github.com/withcoral/coral/issues/3690)) ([71c72ba](https://github.com/withcoral/coral/commit/71c72bab7ed77476c97c18fbda4a3dfc2511d470))
* **run:** reserve and send opt-in outbound attribution headers ([#3687](https://github.com/withcoral/coral/issues/3687)) ([f4d3bec](https://github.com/withcoral/coral/commit/f4d3beccf74938c03eff0e0ca25509de1d73d994))
* **ui:** change organization member role and enablement ([#3682](https://github.com/withcoral/coral/issues/3682)) ([60cca5a](https://github.com/withcoral/coral/commit/60cca5a2a18cc85c94cd91e47a242a6f7dca654e))
* **ui:** link account menu to external organization console ([#3670](https://github.com/withcoral/coral/issues/3670)) ([cdd8f2f](https://github.com/withcoral/coral/commit/cdd8f2ff7c4903d8bf56be8a935fc6e1a3892379))


### Bug Fixes

* **auth:** harden SAML assertion checks and compile-time refusal codes ([#3689](https://github.com/withcoral/coral/issues/3689)) ([bce91bd](https://github.com/withcoral/coral/commit/bce91bd26b8bf54e6d1131fc331c8591184d76ea))
* **auth:** require bearer tokens and JSON requests on lifecycle listener ([#3698](https://github.com/withcoral/coral/issues/3698)) ([9d37942](https://github.com/withcoral/coral/commit/9d37942f06e0027fb177a38e16d3e7375fd20877))
* **auth:** serialize bootstrap General provisioning with workspace creation ([#3656](https://github.com/withcoral/coral/issues/3656)) ([c96af84](https://github.com/withcoral/coral/commit/c96af84b3867a37c6619633d2cdeb6e080983736))
* **chart:** fail the upgrade gate when GitHub does not list the releases ([#3648](https://github.com/withcoral/coral/issues/3648)) ([17fb148](https://github.com/withcoral/coral/commit/17fb148328d7e5a28c42cae9f101f1258ea7555b))
* **deps:** update Rust dependencies and clear nine security advisories ([#3662](https://github.com/withcoral/coral/issues/3662)) ([3b504a9](https://github.com/withcoral/coral/commit/3b504a9b9ee26de450b1e92e35b36f7a740be012))
* **ui:** ask whose account a provider uses only once ([#3669](https://github.com/withcoral/coral/issues/3669)) ([8455df7](https://github.com/withcoral/coral/commit/8455df77dd0dc1c3aa35adf0fc7c9e83ab832d8b))
* **ui:** show no button while a provider is being added ([#3685](https://github.com/withcoral/coral/issues/3685)) ([d6aef11](https://github.com/withcoral/coral/commit/d6aef11eec3fbc4d91033c42775783e1c30e0cb8))

## [1.13.1](https://github.com/withcoral/coral/compare/v1.13.0...v1.13.1) (2026-12-01)


### Bug Fixes

* **chart:** upgrade from the newest release that shipped its chart ([#3645](https://github.com/withcoral/coral/issues/3645)) ([4687352](https://github.com/withcoral/coral/commit/4687352e9b320da90e5b8d2dc1b4f8cb49486316))

## [1.13.0](https://github.com/withcoral/coral/compare/v1.12.0...v1.13.0) (2026-12-01)


### Features

* **auth:** carry the identity provider's issuer and subject in User access tokens ([#3636](https://github.com/withcoral/coral/issues/3636)) ([5cd7c3d](https://github.com/withcoral/coral/commit/5cd7c3db6eb4ccf94b287da34ff36265d5e4d312))
* **auth:** publish signing key JWKS endpoint and jwks_uri ([#3635](https://github.com/withcoral/coral/issues/3635)) ([0739f69](https://github.com/withcoral/coral/commit/0739f690feaf8c983c328416dbf6735920f041c7))
* **mcp:** serve requests whose address has a query ([#3634](https://github.com/withcoral/coral/issues/3634)) ([06dd0da](https://github.com/withcoral/coral/commit/06dd0da172ef8831b63f16cb1a9e83322d3055b8))


### Bug Fixes

* **chart:** keep the chart's appVersion at Coral's version on release ([#3641](https://github.com/withcoral/coral/issues/3641)) ([8dcb09c](https://github.com/withcoral/coral/commit/8dcb09c9f37d8138599471ebbbbafcffec7d54a8))

## [1.12.0](https://github.com/withcoral/coral/compare/v1.11.0...v1.12.0) (2026-12-01)


### Features

* **auth:** send iss in every authorization response ([#3633](https://github.com/withcoral/coral/issues/3633)) ([c791b72](https://github.com/withcoral/coral/commit/c791b72f23507b11922602ff64a63e9f573be378))
* **chart:** add a core Helm chart that installs Coral end to end ([#3537](https://github.com/withcoral/coral/issues/3537)) ([d84da73](https://github.com/withcoral/coral/commit/d84da733a8a625de1f0674f38ece7b8781781f09))
* **chart:** default sizes, PodDisruptionBudgets and spread across nodes ([#3571](https://github.com/withcoral/coral/issues/3571)) ([79c928d](https://github.com/withcoral/coral/commit/79c928d2e3ed5fd1d385c493f860a4b945608e7e))
* **chart:** gate releases on an upgrade under load and a rollback ([#3630](https://github.com/withcoral/coral/issues/3630)) ([2f7227e](https://github.com/withcoral/coral/commit/2f7227e63fabe1400ad7866c3ea45c83b5428120))
* **chart:** optional egress NetworkPolicy for Run Executors ([#3637](https://github.com/withcoral/coral/issues/3637)) ([8b319cd](https://github.com/withcoral/coral/commit/8b319cd5855f0b24cf41883d37c4be5f5d3111f5))
* **chart:** publish a signed chart and images.txt with every release ([#3576](https://github.com/withcoral/coral/issues/3576)) ([015249b](https://github.com/withcoral/coral/commit/015249b7ebe8cf3e560beaf49a1a86a7565e3f02))
* **chart:** pull every image from a mirror registry ([#3575](https://github.com/withcoral/coral/issues/3575)) ([76a39eb](https://github.com/withcoral/coral/commit/76a39eb1d47cb579180e080abd3b1842319bfa69))
* **chart:** render an Ingress or an HTTPRoute ([#3561](https://github.com/withcoral/coral/issues/3561)) ([435ed19](https://github.com/withcoral/coral/commit/435ed1904d2e0062ccfbb6520b18be6b080d18f7))
* **chart:** scale Run Executors and document their settings ([#3629](https://github.com/withcoral/coral/issues/3629)) ([a3b2695](https://github.com/withcoral/coral/commit/a3b2695d3a55a3dd037f2533db1f21595abc226f))
* **chart:** spread Reef's gRPC calls with an Envoy sidecar ([#3573](https://github.com/withcoral/coral/issues/3573)) ([5848112](https://github.com/withcoral/coral/commit/5848112ae69d09c5828a8b2da8ad66ba40ffddbf))
* **chart:** wire cloud access, a private database CA and Usage Reports ([#3563](https://github.com/withcoral/coral/issues/3563)) ([407ee83](https://github.com/withcoral/coral/commit/407ee83735a9fd71f11ee1be14446d31353ae843))
* **run:** count put-backs and reconnects, and log each refused dial ([#3577](https://github.com/withcoral/coral/issues/3577)) ([e3afd22](https://github.com/withcoral/coral/commit/e3afd225493f1643c12adaa1fa92d770cf6e04dc))
* **run:** export a Run Executor's own telemetry over OTLP ([#3552](https://github.com/withcoral/coral/issues/3552)) ([cb36a62](https://github.com/withcoral/coral/commit/cb36a625ea626804052b73f7fa0550b81adf347c))
* **run:** report a Run Executor's room and put its logs on the Run's trace ([#3582](https://github.com/withcoral/coral/issues/3582)) ([e2cdd46](https://github.com/withcoral/coral/commit/e2cdd466dcdd893ed0bfc7e4961aa030512f2304))
* **run:** report the Run queue and the linked Run Executors ([#3555](https://github.com/withcoral/coral/issues/3555)) ([5da2c90](https://github.com/withcoral/coral/commit/5da2c908ed09539ffe2bc162bc6e0786abcad460))
* **run:** trace each compile ([#3572](https://github.com/withcoral/coral/issues/3572)) ([fe753bc](https://github.com/withcoral/coral/commit/fe753bc6607f0b39de244c7531da21447c6857c5))
* **sub-agent:** include time and weekday in the brief header ([#3569](https://github.com/withcoral/coral/issues/3569)) ([afbd784](https://github.com/withcoral/coral/commit/afbd7842671c47cb795fada44bd75dee9906380e))
* **ui:** start a sign-in over a session and show a failed sign-in's code ([#3534](https://github.com/withcoral/coral/issues/3534)) ([abbf6b3](https://github.com/withcoral/coral/commit/abbf6b358ecfb62a83ec7f92ad9e77a5c99ce3f1))


### Bug Fixes

* **auth:** keep the sign-ins of two deployments on one host apart ([#3580](https://github.com/withcoral/coral/issues/3580)) ([d85a4bc](https://github.com/withcoral/coral/commit/d85a4bca70f9e3661859d014cfe6b64077e63409))
* **chart:** keep coral-web's calls working while a coral pod stops ([#3632](https://github.com/withcoral/coral/issues/3632)) ([73d5ec2](https://github.com/withcoral/coral/commit/73d5ec24bf1a1632ea1291d0f3afa1fdff575556))
* **run:** send a retiring Run Executor no compile while its Runs finish ([#3627](https://github.com/withcoral/coral/issues/3627)) ([c8eb13d](https://github.com/withcoral/coral/commit/c8eb13d4b77541114734e1a1168d156b898714d2))
* **ui:** show setup's default servers in a scrolling box ([#3557](https://github.com/withcoral/coral/issues/3557)) ([743f0d1](https://github.com/withcoral/coral/commit/743f0d14d94514302fa4faaa2e546468b091f5ec))


### Reverts

* **auth:** keep the sign-ins of two deployments on one host apart ([#3583](https://github.com/withcoral/coral/issues/3583)) ([d2befe3](https://github.com/withcoral/coral/commit/d2befe3ead902b10e60bbdd09755548398c0b9c7))

## [1.11.0](https://github.com/withcoral/coral/compare/v1.10.0...v1.11.0) (2026-11-26)


### Features

* **credentials:** let an Agent's Account take Secret References ([#3374](https://github.com/withcoral/coral/issues/3374)) ([6fb153d](https://github.com/withcoral/coral/commit/6fb153dcb95fba24c1ed966e6664949d583245b3))
* **recipes:** add the Airspeed recipes ([#3539](https://github.com/withcoral/coral/issues/3539)) ([6b62a65](https://github.com/withcoral/coral/commit/6b62a653b7db8a0eacda299e4e6a37525dfcd6b2))
* **run:** accept Run Executors that Coral did not start ([#3407](https://github.com/withcoral/coral/issues/3407)) ([fc5a6d7](https://github.com/withcoral/coral/commit/fc5a6d7be9b446f79ed16be55f9999d6afb1fbca))
* **run:** commit outside requests for a Run Executor's Run and wake its stream ([#3372](https://github.com/withcoral/coral/issues/3372)) ([21b499f](https://github.com/withcoral/coral/commit/21b499f2ed72c82e1cbcd2c37d073dc9e8a947ff))
* **run:** execute every Run on a local Run Executor ([#3392](https://github.com/withcoral/coral/issues/3392)) ([e5c8bd3](https://github.com/withcoral/coral/commit/e5c8bd3779ac2dc441168dd6420074f2952ddaff))
* **run:** run a Run Executor from the Coral image ([#3410](https://github.com/withcoral/coral/issues/3410)) ([6f67854](https://github.com/withcoral/coral/commit/6f67854db6589b3f6e3695de1c29437769305641))
* **run:** sweep the Runs that Run Executors hold ([#3352](https://github.com/withcoral/coral/issues/3352)) ([9550af1](https://github.com/withcoral/coral/commit/9550af1fcfa04158e4d922103dcb9ff97bf8ecf4))
* **search:** run the Embedder on more than one core with `[search] embedder_cores` ([#3389](https://github.com/withcoral/coral/issues/3389)) ([540f1bd](https://github.com/withcoral/coral/commit/540f1bdf0e086d923e5ded7393afc3fae1973438))
* **secret-store:** read Credential Fields from AWS Secrets Manager ([#3387](https://github.com/withcoral/coral/issues/3387)) ([ff83d7e](https://github.com/withcoral/coral/commit/ff83d7e8140c58cecfffddba4908739f87d5c633))
* **sub-agent:** answer a lead's agent call with one model call ([#3332](https://github.com/withcoral/coral/issues/3332)) ([b8c3934](https://github.com/withcoral/coral/commit/b8c3934ad3700992dfb6c6b744e8cfa638c5d33d))
* **sub-agent:** compact a thread that nears the model's context window ([#3338](https://github.com/withcoral/coral/issues/3338)) ([40a529a](https://github.com/withcoral/coral/commit/40a529a447cd0ae3c0dda0ba760d29752b9c9125))
* **sub-agent:** give the Sub-agent its own search tool ([#3336](https://github.com/withcoral/coral/issues/3336)) ([8bf968a](https://github.com/withcoral/coral/commit/8bf968addf1241e80cea287dd0ef940d61693011))
* **sub-agent:** interrupt a Turn whose Coral Instance stops ([#3335](https://github.com/withcoral/coral/issues/3335)) ([95cfc0c](https://github.com/withcoral/coral/commit/95cfc0c79d8e33efc320c87deb86274afabbde10))
* **sub-agent:** keep a model's reasoning and give it back to the same model ([#3337](https://github.com/withcoral/coral/issues/3337)) ([048e389](https://github.com/withcoral/coral/commit/048e38993299b0a2e118b0732e8f7b4f5eb2a1fb))
* **sub-agent:** let the operator set reasoning_effort for the Sub-agent's model ([#3356](https://github.com/withcoral/coral/issues/3356)) ([e9508dd](https://github.com/withcoral/coral/commit/e9508dd77c7ef23f021e1c00085da40ecb91acd5))
* **sub-agent:** let the Sub-agent's model run Programs with exec, wait and cancel ([#3334](https://github.com/withcoral/coral/issues/3334)) ([2dabb77](https://github.com/withcoral/coral/commit/2dabb77ef95006e54ab1e834e73c1f708d84ba6e))
* **sub-agent:** record when each Turn starts and ends ([#3349](https://github.com/withcoral/coral/issues/3349)) ([03b6d08](https://github.com/withcoral/coral/commit/03b6d08386f5fdd511fec66ef6a4e0f1168a4fff))
* **sub-agent:** serve Coral's agent as coral.agent, a tool of the Coral provider ([#3403](https://github.com/withcoral/coral/issues/3403)) ([467a6ad](https://github.com/withcoral/coral/commit/467a6ad2130713d5480c94ca2f2aaa1689b57edc))
* **sub-agent:** show the lead a Sub-agent's steps and let it reply ([#3342](https://github.com/withcoral/coral/issues/3342)) ([6d05587](https://github.com/withcoral/coral/commit/6d05587241b21996e183410e0134922bfa32433d))
* **sub-agent:** stop a Sub-agent when its Task ends, and cancel its Runs when it is canceled ([#3348](https://github.com/withcoral/coral/issues/3348)) ([086737a](https://github.com/withcoral/coral/commit/086737a0746c01d61783e09352bf8d354f3d6762))
* **sub-agent:** support OpenAI Responses and Anthropic Messages protocols ([#3369](https://github.com/withcoral/coral/issues/3369)) ([0f3d0c3](https://github.com/withcoral/coral/commit/0f3d0c3aec8235ce03bb04c45c35f33ad6b61be4))
* **sub-agent:** trace each Turn and count Turns, model calls, tokens and compactions ([#3340](https://github.com/withcoral/coral/issues/3340)) ([a1c6513](https://github.com/withcoral/coral/commit/a1c6513bb875a95b6baf37318ea54777291dbf8a))
* **ui:** ask source details in a stacked dialog and show setup errors on their fields ([#3424](https://github.com/withcoral/coral/issues/3424)) ([d988fbd](https://github.com/withcoral/coral/commit/d988fbd4b34c2c42da844e8b5b0100ae9f35cb47))
* **ui:** choose each credential's source in a table ([#3425](https://github.com/withcoral/coral/issues/3425)) ([da248c3](https://github.com/withcoral/coral/commit/da248c3f083d37594e9d9ff0a2f944c5b3c63657))
* **ui:** polish secret stores and usage data pages ([#3421](https://github.com/withcoral/coral/issues/3421)) ([e1ff803](https://github.com/withcoral/coral/commit/e1ff80348e879f6425ab9910dc1f386356c45736))
* **ui:** sort the agent accounts, secret stores and activity summary tables ([#3414](https://github.com/withcoral/coral/issues/3414)) ([331532c](https://github.com/withcoral/coral/commit/331532cb234254a2319c7fd54d72f8a6d238eadf))


### Bug Fixes

* **mcp:** show the required actions app from its own tool ([#3393](https://github.com/withcoral/coral/issues/3393)) ([698ba46](https://github.com/withcoral/coral/commit/698ba464ef3cb82b27cb849a2bb0a9693b8d1b4a))
* **postgres:** start on a fresh database whose schema has default privileges ([#3536](https://github.com/withcoral/coral/issues/3536)) ([ca5e948](https://github.com/withcoral/coral/commit/ca5e948f19cde0a6cd119a40f3ef0045394f54aa))
* **run:** compile a new Program while every Run Executor is full ([#3435](https://github.com/withcoral/coral/issues/3435)) ([6c1106f](https://github.com/withcoral/coral/commit/6c1106f312bd75cdd0ee9d066df2fddb61d7b946))
* **run:** count the outputs a Run Executor rejects in Coral's metrics ([#3436](https://github.com/withcoral/coral/issues/3436)) ([123a6d8](https://github.com/withcoral/coral/commit/123a6d8d3f1631f0c3ad0d4c633fe0fc1e6c9836))
* **run:** delete the Run Owner, the Run Inbox and the worker lease ([#3416](https://github.com/withcoral/coral/issues/3416)) ([fd1d7b4](https://github.com/withcoral/coral/commit/fd1d7b4fa476a7a408c0c5cf67dfdd1b676104d5))
* **run:** end a Program's own limit or host loss in one terminal chunk, with no grace ([#3437](https://github.com/withcoral/coral/issues/3437)) ([5621f39](https://github.com/withcoral/coral/commit/5621f39e8edda2b3120d2ef4a19a6aa6f6201ce8))
* **run:** refuse a reopen whose awaited list is out of order ([#3531](https://github.com/withcoral/coral/issues/3531)) ([2e134af](https://github.com/withcoral/coral/commit/2e134afe9cf50d3e1e81b9c8819535c7b53e4122))
* **run:** reopen a Run whose awaited list is longer than a statement binds ([#3532](https://github.com/withcoral/coral/issues/3532)) ([525579b](https://github.com/withcoral/coral/commit/525579b8933a1ec6eae23c45dace0baf615d1004))
* **search:** make an Authored Tool strong by a path word only when the word is rare ([#3430](https://github.com/withcoral/coral/issues/3430)) ([915e79f](https://github.com/withcoral/coral/commit/915e79fcee5fa5e53ffabd54aa64374f91a6fcb1))
* **search:** make an Authored Tool strong by distance, and a rare path word only when it is near enough ([#3438](https://github.com/withcoral/coral/issues/3438)) ([a280f02](https://github.com/withcoral/coral/commit/a280f021cdb6feaf87cf5e68cafe53ca454396ce))
* **search:** stop search index writes before the runtime shuts down ([#3363](https://github.com/withcoral/coral/issues/3363)) ([8d039b1](https://github.com/withcoral/coral/commit/8d039b19ceab11a58084d02a64288e6baf02d0e4))
* **sub-agent:** give the Sub-agent end_task, and show the lead the outcome it records ([#3382](https://github.com/withcoral/coral/issues/3382)) ([0191ff8](https://github.com/withcoral/coral/commit/0191ff840d16d6899c68d1ad7d42953445d70e00))
* **sub-agent:** keep unread tool results through compaction and cancel Runs after a Turn ends ([#3364](https://github.com/withcoral/coral/issues/3364)) ([244ac3c](https://github.com/withcoral/coral/commit/244ac3c0a79586c1ad3c6b0b285d516f3fba888e))
* **sub-agent:** read only wording about the context as a too-long refusal ([#3365](https://github.com/withcoral/coral/issues/3365)) ([7a48e3e](https://github.com/withcoral/coral/commit/7a48e3e3ad1db1f282cf9f703be580854c021bc4))
* **sub-agent:** stop serving the Sub-agent end_task, and drop the outcome from its reply ([#3533](https://github.com/withcoral/coral/issues/3533)) ([d227590](https://github.com/withcoral/coral/commit/d227590f10580e0a0cb30b186f80e27546826262))
* **sub-agent:** use reported token usage for compaction threshold ([#3370](https://github.com/withcoral/coral/issues/3370)) ([674d0aa](https://github.com/withcoral/coral/commit/674d0aaec39fed154bc7622bdc668a24795873da))
* **ui:** draw focus rings inside sidebar rows, scroll areas and dividers ([#3422](https://github.com/withcoral/coral/issues/3422)) ([b72e7a9](https://github.com/withcoral/coral/commit/b72e7a92955f5dfe6e4a1e1c6e28785f05d9ed43))
* **ui:** hide the sign-in step when Coral runs without sign-in ([#3373](https://github.com/withcoral/coral/issues/3373)) ([6613166](https://github.com/withcoral/coral/commit/66131668ddaa9089eae17f6f890994164f5e3fdc))


### Performance Improvements

* **run:** take a Run as soon as it starts to wait ([#3524](https://github.com/withcoral/coral/issues/3524)) ([874541d](https://github.com/withcoral/coral/commit/874541dc7934aec30e8831664110be26872845e9))
* **run:** wait for compile room in order instead of relaying each call ([#3525](https://github.com/withcoral/coral/issues/3525)) ([0bfe33a](https://github.com/withcoral/coral/commit/0bfe33ac38b3582b0fedcc6e0cc5f92aa39578f3))
* **search:** compile out trace-level log records from dependencies ([#3385](https://github.com/withcoral/coral/issues/3385)) ([6f48162](https://github.com/withcoral/coral/commit/6f48162ebd5c94fbbcb13ba7c72328426898aca5))
* **search:** reuse the vector of an unchanged text in the same Workspace ([#3388](https://github.com/withcoral/coral/issues/3388)) ([61ad9f0](https://github.com/withcoral/coral/commit/61ad9f0980f11d0938c7166bbfa896531728342c))
* **workspaces:** read a resource's etag and times from its own row ([#3346](https://github.com/withcoral/coral/issues/3346)) ([4460cf3](https://github.com/withcoral/coral/commit/4460cf38ca9c28d356c65d1d63e8b2e492e352c5))

## [1.10.0](https://github.com/withcoral/coral/compare/v1.9.0...v1.10.0) (2026-11-19)


### Features

* **edition:** report the Edition and each Enterprise Feature's state ([#3351](https://github.com/withcoral/coral/issues/3351)) ([a0f49db](https://github.com/withcoral/coral/commit/a0f49dbd76a881ca74f43bae17489bc3f2054514))
* **edition:** trust the production License signing key ([#3359](https://github.com/withcoral/coral/issues/3359)) ([38755f4](https://github.com/withcoral/coral/commit/38755f4129aed2d098c09c331abfcf6665b917f4)), closes [#3266](https://github.com/withcoral/coral/issues/3266)
* **run:** drain a Coral Instance's Run streams, not its Runs ([#3353](https://github.com/withcoral/coral/issues/3353)) ([44ea564](https://github.com/withcoral/coral/commit/44ea56469560909a3d15c8ffc4412c20ac825700))

## [1.9.0](https://github.com/withcoral/coral/compare/v1.8.0...v1.9.0) (2026-11-19)


### Features

* **desktop:** hide secret stores on Desktop ([#3228](https://github.com/withcoral/coral/issues/3228)) ([a5229f7](https://github.com/withcoral/coral/commit/a5229f7d96280092581bb1ff92bf8064f22e9e33))
* **edition:** set the Edition from a License ([#3295](https://github.com/withcoral/coral/issues/3295)) ([43292f8](https://github.com/withcoral/coral/commit/43292f89b1f58f16bc6030b3b4df4ef077f25a7f))
* **run:** compile Programs on local Run Executors ([#3077](https://github.com/withcoral/coral/issues/3077)) ([7a1d364](https://github.com/withcoral/coral/commit/7a1d3644007a303ac603eb6b44d3947e04a8a395))
* **run:** count a Run's time limit from when its Program starts ([#2927](https://github.com/withcoral/coral/issues/2927)) ([f2409bc](https://github.com/withcoral/coral/commit/f2409bc22bff6006d77b3022eb28b41dbefcd7ed)), closes [#2901](https://github.com/withcoral/coral/issues/2901)
* **run:** log an outside request to a Run that is slow to be recorded ([#3122](https://github.com/withcoral/coral/issues/3122)) ([4002283](https://github.com/withcoral/coral/commit/4002283d8b566b7d05031972790f54a19f19f46d))
* **run:** reconnect a Run from its Run Executor ([#3133](https://github.com/withcoral/coral/issues/3133)) ([bbb8a84](https://github.com/withcoral/coral/commit/bbb8a8497a4ca95e1ce6c4a24387167f5ff832b9)), closes [#2898](https://github.com/withcoral/coral/issues/2898)
* **run:** reconnect a Run's stream on any Coral Instance ([#3315](https://github.com/withcoral/coral/issues/3315)) ([87c46a1](https://github.com/withcoral/coral/commit/87c46a1656990e72af77b2b678d48012fee7f4b4))
* **run:** relay a compile through the database to a Coral Instance with room ([#3132](https://github.com/withcoral/coral/issues/3132)) ([37c1ca9](https://github.com/withcoral/coral/commit/37c1ca9bac9c59f62742b1e2ceaf6f02fe226471))
* **run:** retire a Run Executor once its Runs end ([#3134](https://github.com/withcoral/coral/issues/3134)) ([823fdc7](https://github.com/withcoral/coral/commit/823fdc754888302232660b7eb0913105a1784f0b)), closes [#2899](https://github.com/withcoral/coral/issues/2899)
* **run:** serve a Run stream: open, start, and commit a Program's requests ([#3265](https://github.com/withcoral/coral/issues/3265)) ([e4e8eed](https://github.com/withcoral/coral/commit/e4e8eedbdb726759ec6ec3620c52dbe139dad8a9))
* **run:** take waiting Runs for the pull stream with the most room ([#3215](https://github.com/withcoral/coral/issues/3215)) ([ee340f6](https://github.com/withcoral/coral/commit/ee340f624752bed3adf045eee60f3b31ca5a2707))
* **run:** write a Run stream's end at its deadline before terminating its Program ([#3298](https://github.com/withcoral/coral/issues/3298)) ([73fbfda](https://github.com/withcoral/coral/commit/73fbfda249935cb5bdbe682477183c263be2ef2c))
* **search:** add the semantic_search_enabled setting and the Postgres vector table ([#3072](https://github.com/withcoral/coral/issues/3072)) ([888fa75](https://github.com/withcoral/coral/commit/888fa75a2ccd5cb702dee1f79696b4217af8d399))
* **search:** download the search model when no folder holds it ([#3095](https://github.com/withcoral/coral/issues/3095)) ([b1b7b9d](https://github.com/withcoral/coral/commit/b1b7b9de63d190d20b41301e980da1e52aa8bbf9))
* **search:** find a Provider Tool by semantic search on Postgres ([#3136](https://github.com/withcoral/coral/issues/3136)) ([2447dee](https://github.com/withcoral/coral/commit/2447dee95fcd05d694f984aecbb8a5f2edaa0fe5))
* **search:** find Private Tools and Shared Tools by semantic search ([#3171](https://github.com/withcoral/coral/issues/3171)) ([27d0c9d](https://github.com/withcoral/coral/commit/27d0c9d9e9329ccc8910373cac97c5b2e29e1269))
* **search:** find the search model at /opt/coral/models and bundle it in the server image ([#3083](https://github.com/withcoral/coral/issues/3083)) ([9bdf776](https://github.com/withcoral/coral/commit/9bdf776233ede42e95e42ebc4cf4fe2e43c82755))
* **search:** find Tools by semantic search on SQLite ([#3173](https://github.com/withcoral/coral/issues/3173)) ([ff658a1](https://github.com/withcoral/coral/commit/ff658a171b7173613b774d4baf5007d8bb9cf130))
* **search:** give each Search Entity a vector in the background on Postgres ([#3103](https://github.com/withcoral/coral/issues/3103)) ([3d726c0](https://github.com/withcoral/coral/commit/3d726c099d772ee8664f5e0dc36addba625310b0))
* **search:** say when a search matched by words alone, and why ([#3157](https://github.com/withcoral/coral/issues/3157)) ([42bef7f](https://github.com/withcoral/coral/commit/42bef7f19ca1cbf3fe287f6b4584fa27db2ece8f))
* **search:** Search Hits carry no evidence ([#3102](https://github.com/withcoral/coral/issues/3102)) ([5b6681d](https://github.com/withcoral/coral/commit/5b6681dcc8cefc8531fd8bc5ac3cb57a5483c0f7))
* **search:** turn semantic search on by default ([#3268](https://github.com/withcoral/coral/issues/3268)) ([7791e6f](https://github.com/withcoral/coral/commit/7791e6ffac013b2f44604bc9b4f814d3976bed9b))
* **ui:** add a custom CreditCard icon to Wax ([#3178](https://github.com/withcoral/coral/issues/3178)) ([1dadd84](https://github.com/withcoral/coral/commit/1dadd849bfd5bb8be208c69f36270bb76488836b))
* **ui:** add a secondary variant to Wax ExternalLink ([#3176](https://github.com/withcoral/coral/issues/3176)) ([4d21377](https://github.com/withcoral/coral/commit/4d213779a631863ba151de81c84e23d955a1ca3c))
* **ui:** let a visible label name a Wax SegmentedControl ([#3177](https://github.com/withcoral/coral/issues/3177)) ([bd14a6c](https://github.com/withcoral/coral/commit/bd14a6c10a53fe7ae20d2f17c2adc55b30f6100c))
* **ui:** let the top bar show other content in place of breadcrumbs ([#3172](https://github.com/withcoral/coral/issues/3172)) ([c5cf4df](https://github.com/withcoral/coral/commit/c5cf4df4b05a680e351a7b7947e349aacd08255e))
* **ui:** show a Run that waits to start ([#3297](https://github.com/withcoral/coral/issues/3297)) ([8e76fc6](https://github.com/withcoral/coral/commit/8e76fc6bed80a1e7aea5ee6625d6a3ea44826cb9))
* **ui:** switch workspaces from a menu and give the organization's settings their own nav ([#3220](https://github.com/withcoral/coral/issues/3220)) ([ae1a4d9](https://github.com/withcoral/coral/commit/ae1a4d908446cd6f7aecb782dc7ca6f6bebaf693))
* **upgrade:** run an older Coral on a newer database, and refuse an upgrade that skips a version ([#3191](https://github.com/withcoral/coral/issues/3191)) ([3c05fc5](https://github.com/withcoral/coral/commit/3c05fc565576d8198a0e520fc86149a5985b0ce6))


### Bug Fixes

* **auth:** issue access tokens at the request's time ([#3161](https://github.com/withcoral/coral/issues/3161)) ([4e58e8f](https://github.com/withcoral/coral/commit/4e58e8fc85d68b27f7ab29d5af3db2e119e98cf4))
* **auth:** keep a removed member disabled when they sign in again ([#3221](https://github.com/withcoral/coral/issues/3221)) ([14f0c96](https://github.com/withcoral/coral/commit/14f0c965ac72eec3464cc0f9acad9c4a98a6ac5e))
* **auth:** keep an authorization code redeemable when its redemption fails ([#3333](https://github.com/withcoral/coral/issues/3333)) ([91d3d2b](https://github.com/withcoral/coral/commit/91d3d2b617abfc0994422b770a7c68f5b9d5084a))
* **auth:** log which check rejected an OIDC sign-in ([#3185](https://github.com/withcoral/coral/issues/3185)) ([e43c18e](https://github.com/withcoral/coral/commit/e43c18ee1ac00449759f70efee05897b6ddc8e51))
* **auth:** report corrupt stored auth state as a server error, and log database failures ([#3188](https://github.com/withcoral/coral/issues/3188)) ([69b47c3](https://github.com/withcoral/coral/commit/69b47c30d5c74563105e989efc63ef02d359bb6d))
* **auth:** resolve client metadata documents at public addresses only ([#3179](https://github.com/withcoral/coral/issues/3179)) ([4bc9c64](https://github.com/withcoral/coral/commit/4bc9c64c47d23290cd24918aaa6053f00f4a3d08))
* **auth:** stop sign-in failing intermittently with "authorization failed" ([#3214](https://github.com/withcoral/coral/issues/3214)) ([9e1e267](https://github.com/withcoral/coral/commit/9e1e267420deddb67f59abf62243493b774ae90f))
* **auth:** stop sign-in failing intermittently with HTTP 400 ([#3208](https://github.com/withcoral/coral/issues/3208)) ([b6f6c89](https://github.com/withcoral/coral/commit/b6f6c8964f1b2880fa5f7519107553ab122f7b77))
* **desktop:** report data held by another runtime, not a timeout, at the start deadline ([#3264](https://github.com/withcoral/coral/issues/3264)) ([64a8bf6](https://github.com/withcoral/coral/commit/64a8bf6eddd4f94756a74cb58bdb19972a0cc8e1))
* **e2e:** list each listening socket once while other sockets open ([#3289](https://github.com/withcoral/coral/issues/3289)) ([ee6d86f](https://github.com/withcoral/coral/commit/ee6d86f0ffcd710f60d4305d3d874dfece08cdb2))
* **mcp:** ask an Agent whose Registration ended to sign in again, not to retry ([#3263](https://github.com/withcoral/coral/issues/3263)) ([c9d8923](https://github.com/withcoral/coral/commit/c9d89239adfb3a980454a81e5eab9f3d82e28fb7))
* **mcp:** continue the Task when exec gets both task_id and goal ([#3192](https://github.com/withcoral/coral/issues/3192)) ([9a8bcc7](https://github.com/withcoral/coral/commit/9a8bcc7fed8ab4f74de9625835ecba6e40ecccb8))
* **mcp:** date a request by the instant it authenticated at ([#3278](https://github.com/withcoral/coral/issues/3278)) ([4ba43df](https://github.com/withcoral/coral/commit/4ba43dfed749de15428f0ce3ba44f59b05bc3461))
* **mcp:** keep the Run id when exec fails after it accepted the Run ([#3167](https://github.com/withcoral/coral/issues/3167)) ([b174be6](https://github.com/withcoral/coral/commit/b174be66c9214967a6b93864b921f42dd5cd7546))
* **mcp:** report one code for a refusal whichever module wrapped it ([#3256](https://github.com/withcoral/coral/issues/3256)) ([d400dc4](https://github.com/withcoral/coral/commit/d400dc487d9df48cbf9a24a6bd9ab3e4b89d1c46))
* **mcp:** update rmcp to 3.10.0, and check bans and sources on PRs and advisories daily ([#3160](https://github.com/withcoral/coral/issues/3160)) ([be1fd02](https://github.com/withcoral/coral/commit/be1fd0275d0e3c13adac5e05010b0ddd35e6b93a))
* **provider:** date a Publication's later decisions by the host's clock ([#3277](https://github.com/withcoral/coral/issues/3277)) ([dc2d2c5](https://github.com/withcoral/coral/commit/dc2d2c58d44bd5631472b53cbbaf57e7daa73a6c))
* **provider:** date a sign-in's later steps by the host's clock ([#3276](https://github.com/withcoral/coral/issues/3276)) ([1743dc1](https://github.com/withcoral/coral/commit/1743dc10df96ac3049d72c2ac3d205bc27e2ad8a))
* **provider:** keep a Setup signed in when a configuration confirmation races its sign-in ([#3238](https://github.com/withcoral/coral/issues/3238)) ([fca5ac8](https://github.com/withcoral/coral/commit/fca5ac8ceb05e3e7b70303d1dcc6e44c41d387e4))
* **provider:** keep recovering device sign-ins when one stored job is corrupt ([#3240](https://github.com/withcoral/coral/issues/3240)) ([3de9240](https://github.com/withcoral/coral/commit/3de9240a6f429c9c25ff23f09cbad37b6ce9abf4))
* **provider:** keep the Setup when Publication cannot read its credential ([#3159](https://github.com/withcoral/coral/issues/3159)) ([bfc73db](https://github.com/withcoral/coral/commit/bfc73db9d4a7a608983f77ace12a39c0e4c88d8f))
* **provider:** refuse a credential placement that collides with the request ([#3286](https://github.com/withcoral/coral/issues/3286)) ([858082c](https://github.com/withcoral/coral/commit/858082c2894cd8b5388c85d7278bc0eb2318e678))
* **provider:** report a stored row that does not decode as corrupt data ([#3287](https://github.com/withcoral/coral/issues/3287)) ([79730b6](https://github.com/withcoral/coral/commit/79730b68029a8d5e3c2e6c01e949e7f49aa7a67c))
* **providers:** add a provider whose MCP server answers protocol version 2025-03-26 ([#3343](https://github.com/withcoral/coral/issues/3343)) ([d7e1492](https://github.com/withcoral/coral/commit/d7e149257092edf9f72ad423042a53e43be2220f))
* **providers:** keep a device-code authorization open when the database is busy ([#3169](https://github.com/withcoral/coral/issues/3169)) ([61a7bfe](https://github.com/withcoral/coral/commit/61a7bfe2b7bab030f82d3c9d33b71735f01ebaf0))
* **provider:** stop reporting corrupt stored data and Coral faults as invalid input ([#3260](https://github.com/withcoral/coral/issues/3260)) ([7dc9a95](https://github.com/withcoral/coral/commit/7dc9a951c000008ed36fbc7703311c834aaff183))
* **run:** close the Run stream on an Upstream Outcome for a Perform ([#3130](https://github.com/withcoral/coral/issues/3130)) ([06e7c17](https://github.com/withcoral/coral/commit/06e7c17b6c566d415c58ea831005ffc434d30203))
* **run:** list a pending approval by the policy that parked its call ([#3170](https://github.com/withcoral/coral/issues/3170)) ([cb459e5](https://github.com/withcoral/coral/commit/cb459e5f5f18731748480b524823a00b28421119))
* **run:** report a credential collision as an unavailable tool, not a missing account ([#3261](https://github.com/withcoral/coral/issues/3261)) ([54baae1](https://github.com/withcoral/coral/commit/54baae18a5c040fef1091fb33d5e82acd4ca09df))
* **run:** retry a Run's write that a Postgres shutdown cut off ([#3166](https://github.com/withcoral/coral/issues/3166)) ([acfc8a7](https://github.com/withcoral/coral/commit/acfc8a7d7328e166519e364aedeb8b50558373cc))
* **run:** send a compile again when its pull stream ends first ([#3189](https://github.com/withcoral/coral/issues/3189)) ([66611b0](https://github.com/withcoral/coral/commit/66611b0a25a77f1a39a82d2787b6f9b959364b7b))
* **server:** date a private API request by the instant it authenticated at ([#3279](https://github.com/withcoral/coral/issues/3279)) ([dc0eb0b](https://github.com/withcoral/coral/commit/dc0eb0ba4786255886282349f15a692ed44d8ba9))
* **server:** date the local owner's login by the clock, not by zero ([#3331](https://github.com/withcoral/coral/issues/3331)) ([db8e9b0](https://github.com/withcoral/coral/commit/db8e9b05987893da5f3a66cc8f504d8d093f8d8f))
* **server:** refuse a configuration that cannot be served before a fresh root is written ([#3242](https://github.com/withcoral/coral/issues/3242)) ([546b817](https://github.com/withcoral/coral/commit/546b817115d7819fc7cd73f1b19433d8d8fceb63))
* **server:** report a wrapped error's own status on Task and Run reads ([#3258](https://github.com/withcoral/coral/issues/3258)) ([d6a743a](https://github.com/withcoral/coral/commit/d6a743aa7632bf6012a270953e7f22cd94279f39))
* **server:** shut down without waiting for open activity streams ([#3164](https://github.com/withcoral/coral/issues/3164)) ([3c6dfbb](https://github.com/withcoral/coral/commit/3c6dfbbd9c52f75c3419c8379e6a0140b5dadfc0))
* **ui:** grant and revoke secret stores from the workspace list ([#3131](https://github.com/withcoral/coral/issues/3131)) ([9f6b0ce](https://github.com/withcoral/coral/commit/9f6b0ce8ff4d0d3eb463259ba2df76290083d447))
* **ui:** keep pages loading when Coral drops Reef's connection ([#3104](https://github.com/withcoral/coral/issues/3104)) ([9f6161f](https://github.com/withcoral/coral/commit/9f6161fef52e323a572a4ffe4ff459959afe40d5))
* **ui:** keep the organization's settings, usage data included, to its owners ([#3230](https://github.com/withcoral/coral/issues/3230)) ([6705c8c](https://github.com/withcoral/coral/commit/6705c8c5d3df3d80d78d524a2ed6ec85fd500ffa))
* **ui:** say why a change to an organization member was refused ([#3259](https://github.com/withcoral/coral/issues/3259)) ([113903c](https://github.com/withcoral/coral/commit/113903c13292d5688f771a6a3068b6c4d61873bc))
* **ui:** show two initials on every person's avatar ([#3234](https://github.com/withcoral/coral/issues/3234)) ([b388471](https://github.com/withcoral/coral/commit/b388471af156a6387e219dd3b8347503a832b421))


### Performance Improvements

* **credentials:** read a valid token without a write transaction ([#3218](https://github.com/withcoral/coral/issues/3218)) ([5c80a69](https://github.com/withcoral/coral/commit/5c80a698efa02f55923da74b77610094da757756))
* **mcp:** page large Run output in one pass and fill each page ([#3222](https://github.com/withcoral/coral/issues/3222)) ([ff50867](https://github.com/withcoral/coral/commit/ff5086728e0575524e922dc459f42149127fc67a))
* **providers:** publish a Provider with many Tools faster on Postgres ([#3224](https://github.com/withcoral/coral/issues/3224)) ([4fa84d3](https://github.com/withcoral/coral/commit/4fa84d36534e4f46b13086806a048295abba1ae3))
* **run:** build a Tool's response validator once, not on every call ([#3226](https://github.com/withcoral/coral/issues/3226)) ([6d9fc30](https://github.com/withcoral/coral/commit/6d9fc3011e306eec4c4a21612dfbc37e7f8d6b0e))
* **run:** keep one idle isolate warm on a Run Executor ([#3174](https://github.com/withcoral/coral/issues/3174)) ([66aa3c0](https://github.com/withcoral/coral/commit/66aa3c0e7a0e9f77fcd92357db3cd05426b5e05f)), closes [#2900](https://github.com/withcoral/coral/issues/2900)
* **run:** load a Provider's schema graph once for concurrent first calls ([#3225](https://github.com/withcoral/coral/issues/3225)) ([a3b8f36](https://github.com/withcoral/coral/commit/a3b8f369602a9e919bce84863a7c2e9ba4648f41))
* **run:** read a page of approvals, actions and activity in a fixed number of statements ([#3245](https://github.com/withcoral/coral/issues/3245)) ([194ec18](https://github.com/withcoral/coral/commit/194ec1882679278969866af4021b497ca6515f82))
* **run:** resolve a Tool call in a read snapshot ([#3217](https://github.com/withcoral/coral/issues/3217)) ([8981ede](https://github.com/withcoral/coral/commit/8981edeba4ecf7eab09867fa83ebdfdcb54795bf))
* **run:** share a Tool call's schema graph instead of copying it ([#3197](https://github.com/withcoral/coral/issues/3197)) ([19aa03d](https://github.com/withcoral/coral/commit/19aa03d9ead24044f013e6156ceb9105ec4de880))
* **run:** start a Tool call faster on a Provider with many Tools ([#3219](https://github.com/withcoral/coral/issues/3219)) ([1ccbaa2](https://github.com/withcoral/coral/commit/1ccbaa2dfc1b3ee13cfd84312a4f70a0261dfd56))
* **run:** start Tool calls faster by caching each Provider's schema graph ([#3210](https://github.com/withcoral/coral/issues/3210)) ([e38c63b](https://github.com/withcoral/coral/commit/e38c63b8be2df814a875502c63a13890596b331b))
* **search:** rank Postgres lexical search in two stages over fewer candidates ([#3294](https://github.com/withcoral/coral/issues/3294)) ([c7792f5](https://github.com/withcoral/coral/commit/c7792f5ced1ea7bc0df772254bce4f7ee9b6fdc9))
* **tools:** save, delete and publish tools without loading whole definitions ([#3244](https://github.com/withcoral/coral/issues/3244)) ([a3bc5d9](https://github.com/withcoral/coral/commit/a3bc5d9649e3ec34e718aed59788527381f93b05))
* **workspaces:** load the member, agent and workspace lists without a query for each row ([#3246](https://github.com/withcoral/coral/issues/3246)) ([0a17666](https://github.com/withcoral/coral/commit/0a17666c38e366de03381d47101e5d2b6081e46d))

## [1.8.0](https://github.com/withcoral/coral/compare/v1.7.0...v1.8.0) (2026-11-13)


### Features

* **credentials:** let operators define Secret Stores ([#2934](https://github.com/withcoral/coral/issues/2934)) ([4bb1f75](https://github.com/withcoral/coral/commit/4bb1f75d70b2250661f45cd7b54ccdd9f0c5d464))
* **credentials:** let Organization Owners grant Secret Stores to Workspaces ([#2955](https://github.com/withcoral/coral/issues/2955)) ([bbe8ba7](https://github.com/withcoral/coral/commit/bbe8ba713679613886b2d035eac727c656f34050))
* **credentials:** read a shared Account's Credential Fields from a Secret Store ([#2956](https://github.com/withcoral/coral/issues/2956)) ([9b4502e](https://github.com/withcoral/coral/commit/9b4502e171f720ea6bd26e38ed24124f7247ea66))
* **credentials:** read Credential Fields from a Vault or OpenBao KV v2 Secret Store ([#3082](https://github.com/withcoral/coral/issues/3082)) ([f551581](https://github.com/withcoral/coral/commit/f55158181d3cdf31fd24ccd8a7d3019afb80a317))
* **credentials:** read Credential Fields from environment variables with an env Secret Store ([#3080](https://github.com/withcoral/coral/issues/3080)) ([b8d236f](https://github.com/withcoral/coral/commit/b8d236f94b054932a2431f5e8375743ab503b28e))
* **credentials:** show saved Secret References, and set them when adding a Provider ([#2964](https://github.com/withcoral/coral/issues/2964)) ([1147b4f](https://github.com/withcoral/coral/commit/1147b4fb5569f81a96277b301fb575ec367858a3))


### Bug Fixes

* **ui:** make the Accounts table sortable ([#3111](https://github.com/withcoral/coral/issues/3111)) ([8973f20](https://github.com/withcoral/coral/commit/8973f20dd09122f6f20675c0cebd069feb528484))
* **ui:** report an expired session when its access token ends with it ([#3107](https://github.com/withcoral/coral/issues/3107)) ([50aeb98](https://github.com/withcoral/coral/commit/50aeb98e6744852cc6ecf5428e853b496af784e4))

## [1.7.0](https://github.com/withcoral/coral/compare/v1.6.0...v1.7.0) (2026-11-12)


### Features

* print each database migration while an upgrade applies it ([#3085](https://github.com/withcoral/coral/issues/3085)) ([9bb9fcd](https://github.com/withcoral/coral/commit/9bb9fcdbe0148e7b428c673b784a5b6b4ceb38fd))
* **run:** compile on a Run Executor over its pull stream ([#2952](https://github.com/withcoral/coral/issues/2952)) ([dc76180](https://github.com/withcoral/coral/commit/dc76180f32722c4731c951078af20e9171af7d43)), closes [#2894](https://github.com/withcoral/coral/issues/2894)
* **run:** start local Run Executors as children of coral ([#3074](https://github.com/withcoral/coral/issues/3074)) ([025d0a2](https://github.com/withcoral/coral/commit/025d0a2f66d56d2f3f0c81aa20f7605fef06002f)), closes [#2893](https://github.com/withcoral/coral/issues/2893)
* share tools across a workspace, with every callable a Tool ([#3081](https://github.com/withcoral/coral/issues/3081)) ([8b09898](https://github.com/withcoral/coral/commit/8b098984c6e4bd1816466b432956308c61972a50))


### Bug Fixes

* **mcp:** tell the assistant that search finds tools, not records ([#3071](https://github.com/withcoral/coral/issues/3071)) ([af84fd6](https://github.com/withcoral/coral/commit/af84fd6837e593c4730d187856e1b1f8176450af))
* **providers:** accept MCP servers that answer 401 to OAuth metadata lookups ([#3066](https://github.com/withcoral/coral/issues/3066)) ([0adedc2](https://github.com/withcoral/coral/commit/0adedc22f6565406b86a59b855e03dce953e165a))
* **search:** keep health checks answering while the search index rebuilds ([#3084](https://github.com/withcoral/coral/issues/3084)) ([0ed4aef](https://github.com/withcoral/coral/commit/0ed4aef133c40233d8758cf7b35fcd649cd98529))
* **ui:** simplify provider icon upload ([#3019](https://github.com/withcoral/coral/issues/3019)) ([ecc4600](https://github.com/withcoral/coral/commit/ecc460022196411b1b846bf69b5cdc0f890d8a6f))


### Performance Improvements

* **ui:** load workspace activity independently ([#3039](https://github.com/withcoral/coral/issues/3039)) ([9d71bbb](https://github.com/withcoral/coral/commit/9d71bbb7c54867dbd187165ae4082feb0697dd1d))

## [1.6.0](https://github.com/withcoral/coral/compare/v1.5.0...v1.6.0) (2026-11-10)


### Features

* **mcp:** save and delete Saved Functions from Programs ([#2942](https://github.com/withcoral/coral/issues/2942)) ([0ea2de3](https://github.com/withcoral/coral/commit/0ea2de360a6ac42f1e6429045afd49362047f5f2))
* **mcp:** serve MCP requests without sessions so any Coral Instance answers ([#2719](https://github.com/withcoral/coral/issues/2719)) ([36a8521](https://github.com/withcoral/coral/commit/36a85215503d7118eb3f3aab851d9da2da055b36))
* **mcp:** tell the assistant how to hand a Run to its user and show the link while it waits ([#2846](https://github.com/withcoral/coral/issues/2846)) ([fc6ba03](https://github.com/withcoral/coral/commit/fc6ba03147888ffb25ddf1f8948fc3846637ff47))
* **run:** add coral run-executor, which dials Coral and opens its pull stream ([#2932](https://github.com/withcoral/coral/issues/2932)) ([3b3aed7](https://github.com/withcoral/coral/commit/3b3aed7686002082d514628e5694371ac7b6f74c)), closes [#2891](https://github.com/withcoral/coral/issues/2891)
* **run:** add the cpu_limit_exceeded failure code ([#2923](https://github.com/withcoral/coral/issues/2923)) ([ce0bb59](https://github.com/withcoral/coral/commit/ce0bb5917ff70c660eacf74d573790062e438165)), closes [#2887](https://github.com/withcoral/coral/issues/2887)
* **run:** enforce the Run CPU Budget ([#2929](https://github.com/withcoral/coral/issues/2929)) ([f4ebd32](https://github.com/withcoral/coral/commit/f4ebd32db37ca7cf317f0ec5b398ed931c1d94d6)), closes [#2888](https://github.com/withcoral/coral/issues/2888)
* **run:** listen for Run Executors and hold their pull streams ([#2954](https://github.com/withcoral/coral/issues/2954)) ([1f72a0e](https://github.com/withcoral/coral/commit/1f72a0e1c2e4b936a2201480a5490163d4859a85)), closes [#2892](https://github.com/withcoral/coral/issues/2892)
* **search:** name each caller's namespaces in exec and let provider take several ([#2959](https://github.com/withcoral/coral/issues/2959)) ([92a907c](https://github.com/withcoral/coral/commit/92a907c8ea1861cdb2d32658710ed29aa1f5b01f))
* **ui:** add the usage data page ([#2997](https://github.com/withcoral/coral/issues/2997)) ([3a7b68e](https://github.com/withcoral/coral/commit/3a7b68e057d500ae11b69a7bce17fb14d87b9347))
* **ui:** drop providers with no matching tools from a filtered tools table ([#2943](https://github.com/withcoral/coral/issues/2943)) ([99c700f](https://github.com/withcoral/coral/commit/99c700fb38618ddbf046d121af9cbb85b79741ae))
* **ui:** show tool usage on the provider page and filter tools by policy ([#2940](https://github.com/withcoral/coral/issues/2940)) ([9840bc4](https://github.com/withcoral/coral/commit/9840bc40daf548686e27d56ec14141f2e404825e))
* **usage-data:** send one anonymous usage report a day ([#3001](https://github.com/withcoral/coral/issues/3001)) ([c51bece](https://github.com/withcoral/coral/commit/c51bece9135510b57209759e6d40ab624722097e))


### Bug Fixes

* **desktop:** keep a Quit asked during an update, and let Quit work after a failed update stop ([#2990](https://github.com/withcoral/coral/issues/2990)) ([87d37fa](https://github.com/withcoral/coral/commit/87d37faddf3245eb487b9dd75adf1ce855c51d85))
* **docs:** correct the configuration reference and add the missing settings ([#3017](https://github.com/withcoral/coral/issues/3017)) ([b2c8ad6](https://github.com/withcoral/coral/commit/b2c8ad66c64e507d7e42fd15f6e4b950e091b337))
* **docs:** remove the benchmarks link from the docs footer ([#3007](https://github.com/withcoral/coral/issues/3007)) ([d66dc17](https://github.com/withcoral/coral/commit/d66dc1743032a4b67a2dca0247d78cc2fff29281))
* **mcp:** balance the required-action card and mark its kind with an icon ([#2936](https://github.com/withcoral/coral/issues/2936)) ([d8c9ecf](https://github.com/withcoral/coral/commit/d8c9ecf41b249b05e48b782cd23262dcc7080871))
* **providers:** accept any number of OAuth scopes and explain sign-in discovery failures ([#2988](https://github.com/withcoral/coral/issues/2988)) ([20d3ac7](https://github.com/withcoral/coral/commit/20d3ac730195ec02bec4e773b825a7ec4b82746c))
* **providers:** ask for each tool's server and show only blocking reasons ([#2879](https://github.com/withcoral/coral/issues/2879)) ([3a0f172](https://github.com/withcoral/coral/commit/3a0f172490e3741bcd8393b420f05e4f4c4a4ce3))
* **providers:** read OAuth token responses without leaving copies in freed memory ([#2995](https://github.com/withcoral/coral/issues/2995)) ([a479cb3](https://github.com/withcoral/coral/commit/a479cb3ffda99db09682c0e90fc200069137596a))
* **run:** count an approval by its decision time, not the clock ([#2924](https://github.com/withcoral/coral/issues/2924)) ([5f4806e](https://github.com/withcoral/coral/commit/5f4806e32cd3cb9567f30d3a5be9a27423d6c44b)), closes [#2889](https://github.com/withcoral/coral/issues/2889)
* **run:** end an MCP tool call refused with 401 or 403 as a catchable Tool Error ([#2991](https://github.com/withcoral/coral/issues/2991)) ([6ec4b25](https://github.com/withcoral/coral/commit/6ec4b258c3507e362b014880d018dc5b636f6724))
* **run:** give an MCP tool call refused with 401 or 403 its own upstream_unauthorized code ([#2996](https://github.com/withcoral/coral/issues/2996)) ([1ad0b47](https://github.com/withcoral/coral/commit/1ad0b47f415f9d2d2dee88e86f6284cc3502c23f))
* **run:** rebuild the TypeScript compiler outside a request's deadline ([#2918](https://github.com/withcoral/coral/issues/2918)) ([481392f](https://github.com/withcoral/coral/commit/481392f92a8b4ac9a5ab9375a032d572a10eff6c))
* **ui:** clarify onboarding provider suggestions ([#2951](https://github.com/withcoral/coral/issues/2951)) ([051b11d](https://github.com/withcoral/coral/commit/051b11d9c3b8fa9b3ac80ceae9afaa79e647ad9e))
* **ui:** link the community Slack from the help menu and docs footer ([#3006](https://github.com/withcoral/coral/issues/3006)) ([fd83765](https://github.com/withcoral/coral/commit/fd837655adc771cac114231cc1501f4cb885218d))
* **ui:** name the role button with its role, and match combobox text without its spaces ([#2947](https://github.com/withcoral/coral/issues/2947)) ([eb424a9](https://github.com/withcoral/coral/commit/eb424a90a4463dde8afd1875ea5c7cf4fd5ea1e4))
* **ui:** respect reduced motion in Wax and draw an empty LineChart ([#2871](https://github.com/withcoral/coral/issues/2871)) ([75ba19e](https://github.com/withcoral/coral/commit/75ba19eebfc9872687e4c956d66b0c85f0d83f7d))
* **ui:** sign in again when Coral refuses a provider change for a lapsed sign-in ([#2992](https://github.com/withcoral/coral/issues/2992)) ([2799e50](https://github.com/withcoral/coral/commit/2799e507e0472df8e7ab979a49079b47baf59dca))
* **usage-data:** turn off sending with CORAL_DISABLE_USAGE_DATA ([#3018](https://github.com/withcoral/coral/issues/3018)) ([206eb89](https://github.com/withcoral/coral/commit/206eb8935d593a0ee6d3f1bf5fda40e983e61d6c))


### Performance Improvements

* **activity:** index invocation history and pending actions ([#2993](https://github.com/withcoral/coral/issues/2993)) ([7925641](https://github.com/withcoral/coral/commit/7925641d90b08b0f746c782e2e4a5f7a053e7395))
* **activity:** measure a Task's context by each child's Run key ([#2876](https://github.com/withcoral/coral/issues/2876)) ([7c41676](https://github.com/withcoral/coral/commit/7c4167631ac9c9831056839e24b42f250a0a519c))
* **activity:** speed up activity summaries ([#2877](https://github.com/withcoral/coral/issues/2877)) ([6fe4708](https://github.com/withcoral/coral/commit/6fe47089b60696b167d6f24a1a8e5f373a464516))
* **run:** share one warm compiler between Program Admission and Saved Function save ([#2928](https://github.com/withcoral/coral/issues/2928)) ([c537e02](https://github.com/withcoral/coral/commit/c537e02cdd7aa77dad776e4c8fdd254f59f67c07)), closes [#2890](https://github.com/withcoral/coral/issues/2890)

## [1.5.0](https://github.com/withcoral/coral/compare/v1.4.0...v1.5.0) (2026-11-04)


### Features

* **auth:** accept DCR clients that authenticate with client_secret_post ([#2849](https://github.com/withcoral/coral/issues/2849)) ([55a1a02](https://github.com/withcoral/coral/commit/55a1a0208128aacebe9b8c133696e1e2e4a1c1ce)), closes [#2823](https://github.com/withcoral/coral/issues/2823)
* **auth:** keep MCP clients and Reef signed in with rotating refresh tokens ([#2816](https://github.com/withcoral/coral/issues/2816)) ([3e0debd](https://github.com/withcoral/coral/commit/3e0debd6096fecd25029b9a921d4a4ea0348cf8f))
* **mcp:** sketch the Tool Results a failed Program received ([#2819](https://github.com/withcoral/coral/issues/2819)) ([0f30889](https://github.com/withcoral/coral/commit/0f3088946e04794da55fee72df05a3cea12e37ba))
* **provider:** add Datadog v2 API and per-site MCP endpoints ([#2787](https://github.com/withcoral/coral/issues/2787)) ([5df6217](https://github.com/withcoral/coral/commit/5df6217b5a4eb371d920acd8e7c94779c701bb84))
* **provider:** send every Setup a Program prepares to a person ([#2768](https://github.com/withcoral/coral/issues/2768)) ([d7faeb4](https://github.com/withcoral/coral/commit/d7faeb4fc2c916a8a848fbd3f7fd3674c31a3ca8))
* **recipes:** add the WorkOS recipes ([#2788](https://github.com/withcoral/coral/issues/2788)) ([17d5877](https://github.com/withcoral/coral/commit/17d58772298f19783b39f0906b3a2b24947475c5))
* **run:** name the nearest Call Paths when a Program names no Tool ([#2806](https://github.com/withcoral/coral/issues/2806)) ([1d61caf](https://github.com/withcoral/coral/commit/1d61caf9beb6486fbc51fa59c9e4c3712f7c91c4))
* **search:** let Programs discover through coral.workspace.search ([#2803](https://github.com/withcoral/coral/issues/2803)) ([cb3861f](https://github.com/withcoral/coral/commit/cb3861f35c158d3a8871aa25607af3c1cd33868f))
* **telemetry:** concurrent load metrics ([#2763](https://github.com/withcoral/coral/issues/2763)) ([0fe4ce7](https://github.com/withcoral/coral/commit/0fe4ce78dd6078141dc6ad8d1244b1e7276c2d66))
* **telemetry:** export only allowlisted span and log fields ([#2728](https://github.com/withcoral/coral/issues/2728)) ([c2e5e73](https://github.com/withcoral/coral/commit/c2e5e7301406540fd4e50b774690668656eefdd7))
* **telemetry:** record Coral's stable metric catalog and telemetry drops ([#2747](https://github.com/withcoral/coral/issues/2747)) ([da2539e](https://github.com/withcoral/coral/commit/da2539e194f326c85c8c372d7b4cd205301efaff))
* **ui:** add a compact DescriptionList, gaps and tick labels to LineChart, and five custom icons ([#2786](https://github.com/withcoral/coral/issues/2786)) ([e9d7e4a](https://github.com/withcoral/coral/commit/e9d7e4ad1efd283d3bd529cf8aae6904d5d2406f))
* **ui:** add an Approvals page and move required actions out of Activity ([#2805](https://github.com/withcoral/coral/issues/2805)) ([72e6198](https://github.com/withcoral/coral/commit/72e6198583fcbb5d2e2912149c9f927f773a4ac5))
* **ui:** guide workspace setup with an agent onboarding prompt ([#2681](https://github.com/withcoral/coral/issues/2681)) ([fb78652](https://github.com/withcoral/coral/commit/fb78652e2adb08741d568a9bfd52f105d4295139))
* **ui:** link the Slack setup guide from provider setup ([#2814](https://github.com/withcoral/coral/issues/2814)) ([c64d3c4](https://github.com/withcoral/coral/commit/c64d3c45ded7bf7bed2f7ccd46f67e544a322af2))
* **ui:** open the workspace Overview from home ([#2810](https://github.com/withcoral/coral/issues/2810)) ([2c8b3f8](https://github.com/withcoral/coral/commit/2c8b3f807e2f27d493b412e19c3e1c3d0b5b387a))
* **ui:** show a Run's agent context breakdown, finer durations and Wax syntax colours ([#2852](https://github.com/withcoral/coral/issues/2852)) ([f273f17](https://github.com/withcoral/coral/commit/f273f17dfa3a4799c1839b56233574b027fef92a))
* **ui:** simplify Activity details and inspect large payloads ([#2726](https://github.com/withcoral/coral/issues/2726)) ([44f4310](https://github.com/withcoral/coral/commit/44f431023892095dd7a3f1584148062789a94842))
* **ui:** trace server requests so Coral's gRPC spans have a real parent ([#2766](https://github.com/withcoral/coral/issues/2766)) ([826cc6b](https://github.com/withcoral/coral/commit/826cc6b21272d2cb48cd397fe145ee29db01687f))
* **ui:** upload an icon for a provider ([#2850](https://github.com/withcoral/coral/issues/2850)) ([3362fec](https://github.com/withcoral/coral/commit/3362fecba750c6e6e16429c997871dc8b97be124))
* **ui:** upload an icon for a provider ([#2850](https://github.com/withcoral/coral/issues/2850)) ([be6f856](https://github.com/withcoral/coral/commit/be6f856f9bdb0972747ac1203eed8dd8412c5394))


### Bug Fixes

* **mcp:** let wait batch output until the Run needs attention ([#2784](https://github.com/withcoral/coral/issues/2784)) ([8b87252](https://github.com/withcoral/coral/commit/8b87252ce5fa35da4d458620939f63f4341311b7))
* **run:** name the declared arguments when a Tool argument is unknown ([#2783](https://github.com/withcoral/coral/issues/2783)) ([92e4b55](https://github.com/withcoral/coral/commit/92e4b55626f7377a26614e0dbe2a8f7a539906a1))
* **run:** report a busy or timed-out compiler accurately ([#2764](https://github.com/withcoral/coral/issues/2764)) ([1979efd](https://github.com/withcoral/coral/commit/1979efdc3136d1a7ae7eb8f8e1a219936faa6c4f))
* **search:** stop Saved Function deletes waiting on the search index ([#2781](https://github.com/withcoral/coral/issues/2781)) ([5cee835](https://github.com/withcoral/coral/commit/5cee83511f0bb2ea619c016a2f80cd2ce7c1d3ff))
* **server:** set TCP_NODELAY on accepted gRPC, MCP and auth connections ([#2767](https://github.com/withcoral/coral/issues/2767)) ([e66b24e](https://github.com/withcoral/coral/commit/e66b24e2a958bdd61aca8b6025df09c197252382))
* **telemetry:** keep caller text out of exports and protocol errors ([#2762](https://github.com/withcoral/coral/issues/2762)) ([aef6bf5](https://github.com/withcoral/coral/commit/aef6bf536aecad129a14809e42d125d9f4dd5564))
* **ui:** block every lucide-react dynamic entry point in Wax ([#2789](https://github.com/withcoral/coral/issues/2789)) ([3e7b876](https://github.com/withcoral/coral/commit/3e7b8766d5f5d77fc1964aa245717599a2d4b02d))
* **ui:** follow newest activity with a minimum live record stay ([#2729](https://github.com/withcoral/coral/issues/2729)) ([feca0e7](https://github.com/withcoral/coral/commit/feca0e78165286560d93b7fd5469104ce8c9a312))
* **ui:** keep huge payload lines and code Find marks bounded ([#2759](https://github.com/withcoral/coral/issues/2759)) ([75cdea9](https://github.com/withcoral/coral/commit/75cdea9d0c50f3dabdddbb3ec4c329234fc0ccce))
* **ui:** keep the activity rail closed when Escape beats a key step ([#2851](https://github.com/withcoral/coral/issues/2851)) ([ec54da0](https://github.com/withcoral/coral/commit/ec54da07e2b3aa998f4c99a21135f58995620cfd))
* **ui:** remove workspace onboarding modal ([#2854](https://github.com/withcoral/coral/issues/2854)) ([c82b170](https://github.com/withcoral/coral/commit/c82b1700e343cd7340f3d4a30766a71c7db2ca7e))


### Performance Improvements

* **mcp:** load the core tools in the first request ([#2782](https://github.com/withcoral/coral/issues/2782)) ([f08c348](https://github.com/withcoral/coral/commit/f08c348d910c95fe8a8d1128c1213943414c0190))
* **search:** demote weak matches instead of comparing a shared strength ([#2792](https://github.com/withcoral/coral/issues/2792)) ([7ecd78d](https://github.com/withcoral/coral/commit/7ecd78da8acb1129c39bd9ffe8439c227e9547fe))
* **search:** page search by a plain offset instead of a cursor ([#2824](https://github.com/withcoral/coral/issues/2824)) ([2b954aa](https://github.com/withcoral/coral/commit/2b954aad824936d74515092c327c789042b46ff2))
* **search:** stop reconcile holding the writer and indexing Generations twice ([#2769](https://github.com/withcoral/coral/issues/2769)) ([bdeeae6](https://github.com/withcoral/coral/commit/bdeeae6af06dcc8ee66a3d4800bb521cb857ab6c))
* **search:** write each search row once and recount statistics off the write path ([#2822](https://github.com/withcoral/coral/issues/2822)) ([7b3dad5](https://github.com/withcoral/coral/commit/7b3dad5016edc9f5a1e126d8bf0920b51c42e910))
* **ui:** bundle only the Lucide icons the UI uses ([#2772](https://github.com/withcoral/coral/issues/2772)) ([0b30593](https://github.com/withcoral/coral/commit/0b305934166bcd35a4ddffeb1e05d6073273e289))
* **ui:** keep the providers page fast with large catalogs ([#2770](https://github.com/withcoral/coral/issues/2770)) ([6bebd65](https://github.com/withcoral/coral/commit/6bebd6571ebe572d6de72176e0473be48c7bbe88))
* **ui:** send tool keys instead of resource names to the providers page ([#2771](https://github.com/withcoral/coral/issues/2771)) ([ddee515](https://github.com/withcoral/coral/commit/ddee51506b7bd179411fe7ccb4f8a56c0bec9e42))

## [1.4.0](https://github.com/withcoral/coral/compare/v1.3.0...v1.4.0) (2026-10-29)


### Features

* **desktop:** restart to update from the sidebar notice ([#2725](https://github.com/withcoral/coral/issues/2725)) ([cad7792](https://github.com/withcoral/coral/commit/cad7792e896619ba0a62fbb123a2f42c1ef88c65))
* **mcp:** serve a fixed /mcp endpoint that takes its workspace from sign-in ([#2664](https://github.com/withcoral/coral/issues/2664)) ([cf830db](https://github.com/withcoral/coral/commit/cf830dbd3dddc6116ac432675dda21ca9e37f521))
* **mcp:** trace MCP and auth requests and return the trace ID on tool failures ([#2716](https://github.com/withcoral/coral/issues/2716)) ([7dac856](https://github.com/withcoral/coral/commit/7dac8562e4c4a92b741d74b44169b3e11e507eee))
* **provider:** let Coral decide which routes fit a source and when Connect can start ([#2652](https://github.com/withcoral/coral/issues/2652)) ([ce3975b](https://github.com/withcoral/coral/commit/ce3975b9005fa819f9041b50238d810c61e6ef54))
* **provider:** report each provider's callRoot and callable operations in listProviders ([#2643](https://github.com/withcoral/coral/issues/2643)) ([9eda089](https://github.com/withcoral/coral/commit/9eda089211ee1b6dedcaf77ca13dc74886c9db6e))
* **recipes:** add the Keenable recipe ([#2651](https://github.com/withcoral/coral/issues/2651)) ([1afb93f](https://github.com/withcoral/coral/commit/1afb93f8a910924c15151a144fa96a2e89584b33))
* rename operations to provider tools ([#2702](https://github.com/withcoral/coral/issues/2702)) ([041653c](https://github.com/withcoral/coral/commit/041653c85b7a3617b2597db329a886bd2df09f78))
* **run:** apply a Run's waiting Run Inbox requests when recovery ends it ([#2708](https://github.com/withcoral/coral/issues/2708)) ([8b69a0a](https://github.com/withcoral/coral/commit/8b69a0aa647b06979a170f90b3e9609b3d8cc2a8))
* **run:** change a provider's operation policy with coral.workspace.updatePolicy ([#2667](https://github.com/withcoral/coral/issues/2667)) ([d7f6ee8](https://github.com/withcoral/coral/commit/d7f6ee827d161d895ed21b35b1147e6992c95e7d))
* **run:** give each Program Run a Coral-owned trace ([#2723](https://github.com/withcoral/coral/issues/2723)) ([913a3e8](https://github.com/withcoral/coral/commit/913a3e8aa8916858e0a01f46eea0708195df8993))
* **run:** let approval decisions and MCP prompt answers reach the Run Owner from any Coral Instance ([#2695](https://github.com/withcoral/coral/issues/2695)) ([0134e7a](https://github.com/withcoral/coral/commit/0134e7a4c4805f9661a758f7b49eb3e8760ae267))
* **run:** let cancellations reach the Run Owner from any Coral Instance ([#2683](https://github.com/withcoral/coral/issues/2683)) ([ed45afc](https://github.com/withcoral/coral/commit/ed45afc0ddbddc164a57a31f9d56a2b58c67d88f))
* **run:** read a provider's configuration with coral.workspace.getProvider ([#2598](https://github.com/withcoral/coral/issues/2598)) ([37f37a5](https://github.com/withcoral/coral/commit/37f37a50b254b640d2dab6689ebf94d0515cfaaf))
* **run:** read a provider's operation policy with coral.workspace.getPolicy ([#2661](https://github.com/withcoral/coral/issues/2661)) ([ac517ab](https://github.com/withcoral/coral/commit/ac517abdb6b1aff8fa144695756e5717111f8a65))
* **run:** record which Coral Instance owns each Run ([#2680](https://github.com/withcoral/coral/issues/2680)) ([0d3f43a](https://github.com/withcoral/coral/commit/0d3f43ad38507d173eaa5c42775b8fbd7bced4ca))
* **run:** rename coral.workspace.createProvider to addProvider ([#2648](https://github.com/withcoral/coral/issues/2648)) ([191d095](https://github.com/withcoral/coral/commit/191d09524c10512e2a36bc31a5f2dbc13bf322f2))
* **ui:** add a Brand label and keep password managers out of autocomplete-off fields ([#2718](https://github.com/withcoral/coral/issues/2718)) ([c05bf83](https://github.com/withcoral/coral/commit/c05bf83290dee5bb89f960141d061376d6ae45ff))
* **ui:** add namespace tabs and collapsible groups to the functions table ([#2713](https://github.com/withcoral/coral/issues/2713)) ([ec2824d](https://github.com/withcoral/coral/commit/ec2824d9042f9feb82827c8ec678f9aae4e4a6b1))
* **ui:** dock activity detail beside the table ([#2704](https://github.com/withcoral/coral/issues/2704)) ([79f68bf](https://github.com/withcoral/coral/commit/79f68bfde43102173bb170c0e32241c0241830e7))
* **ui:** gather help links into one sidebar menu ([#2714](https://github.com/withcoral/coral/issues/2714)) ([daba1a0](https://github.com/withcoral/coral/commit/daba1a0cc619c3e42555a765359ce7dea89f85f1))
* **ui:** make the namespace follow the display name until you type one ([#2694](https://github.com/withcoral/coral/issues/2694)) ([ca4b3e4](https://github.com/withcoral/coral/commit/ca4b3e40fb1201a65f1d13122898173455ae7687))
* **ui:** offer the catalog when the provider filter matches nothing ([#2687](https://github.com/withcoral/coral/issues/2687)) ([fd24c93](https://github.com/withcoral/coral/commit/fd24c931185821089263310258b97012361f3e46))
* **ui:** show organization owners a newer Coral release in the sidebar ([#2707](https://github.com/withcoral/coral/issues/2707)) ([f62f69d](https://github.com/withcoral/coral/commit/f62f69d29bb16df7ecf4b16ede95945281aeb8f2))
* **ui:** show progress while a cancel or decision is being recorded ([#2706](https://github.com/withcoral/coral/issues/2706)) ([3604b29](https://github.com/withcoral/coral/commit/3604b29cf51d2b802f41d736b5e76db8a0a878cc))
* **ui:** show the Overview summary as calls, needs you and context ([#2628](https://github.com/withcoral/coral/issues/2628)) ([a788ba3](https://github.com/withcoral/coral/commit/a788ba396b921e6430dfd8aa2b33454396e95bd9))
* **ui:** show who called each tool in workspace activity ([#2722](https://github.com/withcoral/coral/issues/2722)) ([aca342d](https://github.com/withcoral/coral/commit/aca342d8e45c5c3c274b26b6246c77d9813f8348))
* **ui:** title each browser tab with the page's breadcrumb trail ([#2649](https://github.com/withcoral/coral/issues/2649)) ([6bb6918](https://github.com/withcoral/coral/commit/6bb69181ef9ba2e2559126ca761b0b3e26ecee6e))


### Bug Fixes

* **db:** renumber the Run Inbox migration to 0043 ([#2691](https://github.com/withcoral/coral/issues/2691)) ([1e13b83](https://github.com/withcoral/coral/commit/1e13b839ce6d53b3b6e32eada238897a26aa277e))
* **desktop:** update Electron and UI test tooling past security advisories ([#2678](https://github.com/withcoral/coral/issues/2678)) ([ea9a5a5](https://github.com/withcoral/coral/commit/ea9a5a5c4d8110e1b09265a1dd89ebdca4742b98))
* **provider:** offer Connect for a typed credential held during discovery, and say where replacement credentials go ([#2653](https://github.com/withcoral/coral/issues/2653)) ([cde6ddc](https://github.com/withcoral/coral/commit/cde6ddc3ee2b0da12655d61902069109db2e5605))
* **provider:** tell an agent to call addProvider again after provider_publication_failed ([#2654](https://github.com/withcoral/coral/issues/2654)) ([f13750d](https://github.com/withcoral/coral/commit/f13750d9242310cfe78185fdedebd154a50cf573))
* **ui:** advance Activity Live after the followed run ends ([#2618](https://github.com/withcoral/coral/issues/2618)) ([919ed54](https://github.com/withcoral/coral/commit/919ed54ff733152b88a110f127e91df5c3b0a799))
* **ui:** connect your account in a dialog and remove the operation policy page ([#2647](https://github.com/withcoral/coral/issues/2647)) ([3bf6fd6](https://github.com/withcoral/coral/commit/3bf6fd638772aac77d155c2d842486dd9e2869e5))
* **ui:** fade scroll areas into whatever background is behind them ([#2720](https://github.com/withcoral/coral/issues/2720)) ([09aa0be](https://github.com/withcoral/coral/commit/09aa0beebdaff66cf6267509b1fae0e66b6a3a8d))
* **ui:** show the members-only info tip beside the page title ([#2658](https://github.com/withcoral/coral/issues/2658)) ([d705a2c](https://github.com/withcoral/coral/commit/d705a2ceddb96310703f40ef74cc1088c2a82eda))
* **ui:** show the white coral mark in dark browser tabs ([#2696](https://github.com/withcoral/coral/issues/2696)) ([0e2d89a](https://github.com/withcoral/coral/commit/0e2d89ae005d720fdc0c7143b13b264585be36d2))
* **ui:** use the website's coral mark for the browser tab and app icons ([#2690](https://github.com/withcoral/coral/issues/2690)) ([27ccfd0](https://github.com/withcoral/coral/commit/27ccfd0206ca360b9e65b75950ee913344afe8e8))

## [1.3.0](https://github.com/withcoral/coral/compare/v1.2.0...v1.3.0) (2026-10-23)


### Features

* animate Activity detail navigation ([#2581](https://github.com/withcoral/coral/issues/2581)) ([c49a708](https://github.com/withcoral/coral/commit/c49a70809c3105237cfeee29839d8a9f8bea5272))
* **auth:** finish OAuth sign-ins on any Coral process ([#2587](https://github.com/withcoral/coral/issues/2587)) ([62d022c](https://github.com/withcoral/coral/commit/62d022c9e0e28503cfdc5a7d1ae952e72d0d7f16))
* follow live activity in Activity ([#2568](https://github.com/withcoral/coral/issues/2568)) ([5e42272](https://github.com/withcoral/coral/commit/5e4227239937d572ff88e63f19d7ceae604f1a1f))
* **provider:** let members and agents call coral.workspace.listProviders ([#2616](https://github.com/withcoral/coral/issues/2616)) ([4d18a62](https://github.com/withcoral/coral/commit/4d18a6220625fdc403743ad096c7338dab9b5daf))
* **run:** move Run, approval and connection deadlines into Run Owner timers ([#2592](https://github.com/withcoral/coral/issues/2592)) ([cebb89f](https://github.com/withcoral/coral/commit/cebb89fda84daeaf7846b9d4d2635d6c13329297))
* **run:** recover Runs with an expired-lease sweep and drain them on shutdown ([#2614](https://github.com/withcoral/coral/issues/2614)) ([3fb00ae](https://github.com/withcoral/coral/commit/3fb00ae08b0691394bf4c84ded1067cbb871af42))
* **ui:** fill the agent page with its accounts and recent activity ([#2617](https://github.com/withcoral/coral/issues/2617)) ([44d0815](https://github.com/withcoral/coral/commit/44d0815bffe2be839a94b4d09a24b0fff672e709))
* **ui:** move Add members and Create agent to their toolbars ([#2611](https://github.com/withcoral/coral/issues/2611)) ([22f2ea5](https://github.com/withcoral/coral/commit/22f2ea58dd3d6a933ef6dc94da0b1d12332366c6))
* **ui:** show an agent's accounts and recent activity on its page ([#2586](https://github.com/withcoral/coral/issues/2586)) ([e0c4f90](https://github.com/withcoral/coral/commit/e0c4f905a5cf26c97e55fb74730d29220599f808))


### Bug Fixes

* **db:** renumber the OAuth authorization codes migration to 0040 ([#2622](https://github.com/withcoral/coral/issues/2622)) ([787736d](https://github.com/withcoral/coral/commit/787736dcf264a7c1bd7f69c3f5650d662eb397a8))
* **release:** show release notes on the Desktop feed and container packages ([#2604](https://github.com/withcoral/coral/issues/2604)) ([d558c2f](https://github.com/withcoral/coral/commit/d558c2f56becca1d63a43e2b66b3a59fe062519b))
* **ui:** count search and describe context in the Overview summary ([#2607](https://github.com/withcoral/coral/issues/2607)) ([c7f6bb5](https://github.com/withcoral/coral/commit/c7f6bb519f8d032d428509e95d424ebf80063568))
* **ui:** preserve the final-value row during activity navigation ([#2621](https://github.com/withcoral/coral/issues/2621)) ([edbd6f8](https://github.com/withcoral/coral/commit/edbd6f8cade490d967f8e8dc4adfd37b6d5efe7c))
* **ui:** show each member's email in the members table ([#2606](https://github.com/withcoral/coral/issues/2606)) ([e42b378](https://github.com/withcoral/coral/commit/e42b37836f91a20899b128cd9f84792887e9be45))
* **ui:** show submit progress with a spinner on every form ([#2583](https://github.com/withcoral/coral/issues/2583)) ([ce15691](https://github.com/withcoral/coral/commit/ce1569120e7cea96fddfab977eec11bbf3aad8f1))


### Performance Improvements

* **run:** wake parked Invocations through the Run Owner instead of polling ([#2609](https://github.com/withcoral/coral/issues/2609)) ([f350b15](https://github.com/withcoral/coral/commit/f350b158b7434589b5ecc70cd93d119e444d43bf))
* **search:** cut peak memory when indexing a large provider ([#2626](https://github.com/withcoral/coral/issues/2626)) ([61bf3bb](https://github.com/withcoral/coral/commit/61bf3bb2354108e801f5019cbd85119dd5894e77))
* **search:** delete SQLite text index rows by rowid, not by scan ([#2605](https://github.com/withcoral/coral/issues/2605)) ([b616163](https://github.com/withcoral/coral/commit/b616163ad57700dc5488eefb4d79697065a2d8fc))

## [1.2.0](https://github.com/withcoral/coral/compare/v1.1.0...v1.2.0) (2026-10-22)


### Features

* **activity:** record authored source locations for calls and outputs ([#2535](https://github.com/withcoral/coral/issues/2535)) ([2d735ca](https://github.com/withcoral/coral/commit/2d735ca98eb3c0edc24f7c6ef3e09cdfc8e91e20))
* **activity:** show persistent Program source beside selected records ([#2569](https://github.com/withcoral/coral/issues/2569)) ([f403819](https://github.com/withcoral/coral/commit/f403819a3de562511f6a4c7bae283f259db0594f))
* add the Claude recipe and read gzipped OpenAPI documents ([#2513](https://github.com/withcoral/coral/issues/2513)) ([07c27a2](https://github.com/withcoral/coral/commit/07c27a29b961e5927174ff876da0c510dd160473))
* **catalog:** share named TypeScript types across a Provider ([#2482](https://github.com/withcoral/coral/issues/2482)) ([256e37d](https://github.com/withcoral/coral/commit/256e37d892d6aef0a4a8518984e5f1748ba1fbad))
* **desktop:** run the runtime on a Postgres database named in desktop.json ([#2485](https://github.com/withcoral/coral/issues/2485)) ([96465a0](https://github.com/withcoral/coral/commit/96465a0864a204d61819edcbbf58fa0373f9837f))
* **functions:** type coral.providers, coral.workspace and coral.functions at Saved Function save ([#2526](https://github.com/withcoral/coral/issues/2526)) ([a465850](https://github.com/withcoral/coral/commit/a4658503d0e9eee8cbdb10476195509f410b3a81))
* **provider:** create the Coral Built-in Provider at coral.workspace in every new Workspace ([#2349](https://github.com/withcoral/coral/issues/2349)) ([06e65ca](https://github.com/withcoral/coral/commit/06e65ca4d7b071a32c4767c0e6cc19c0c5290ece))
* **provider:** store an agent's createProvider request on its Setup ([#2593](https://github.com/withcoral/coral/issues/2593)) ([92847d2](https://github.com/withcoral/coral/commit/92847d2a5304224b2d23a425d77cb838d19ce4fd))
* **provider:** update every Workspace's Built-in Provider catalog at boot ([#2355](https://github.com/withcoral/coral/issues/2355)) ([24615d9](https://github.com/withcoral/coral/commit/24615d980f849b1c8fcd107e3dee79de7a312f1c))
* **reef:** add NextDNS provider recipe ([#2509](https://github.com/withcoral/coral/issues/2509)) ([e44880e](https://github.com/withcoral/coral/commit/e44880e7782dc92703967a147451d5970f9e5c24))
* **reef:** calmer providers table and a flush app shell ([#2462](https://github.com/withcoral/coral/issues/2462)) ([ffe279c](https://github.com/withcoral/coral/commit/ffe279c1be9070ed12b85102cb748c05a7d3e87a))
* **reef:** improve the UI on small screens ([#2531](https://github.com/withcoral/coral/issues/2531)) ([75e020a](https://github.com/withcoral/coral/commit/75e020a2748b8b364845d1d59d4dde6fc183049b))
* **reef:** make the providers rail vertical tabs with an All providers entry ([#2552](https://github.com/withcoral/coral/issues/2552)) ([08d007a](https://github.com/withcoral/coral/commit/08d007a57fbc45ab94f54835f47cb143af67e582))
* **reef:** providers page UI tweaks ([#2562](https://github.com/withcoral/coral/issues/2562)) ([7ca218e](https://github.com/withcoral/coral/commit/7ca218ed615e0f48d07e060f672ce3b1d7a333e8))
* **reef:** put the list pages' main action back in the top bar as a primary button ([#2546](https://github.com/withcoral/coral/issues/2546)) ([761ea6d](https://github.com/withcoral/coral/commit/761ea6d9b7906eca520bca37018dbac2abc1630a))
* **reef:** read ^, $ and * in every filter field ([#2520](https://github.com/withcoral/coral/issues/2520)) ([d322356](https://github.com/withcoral/coral/commit/d322356a90f89de4608a07f05cb24ac253602727))
* **reef:** refuse a provider display name another provider uses ([#2518](https://github.com/withcoral/coral/issues/2518)) ([fdcd473](https://github.com/withcoral/coral/commit/fdcd4731b416f78dd91b9c158af0bca8d93e2c0e))
* **reef:** review provider configuration changes in a dialog ([#2579](https://github.com/withcoral/coral/issues/2579)) ([24417e9](https://github.com/withcoral/coral/commit/24417e91f7f2ddd1d16496a0dc4b32f2738bc595))
* **reef:** show search indexing failures on a Provider and its Operations ([#2504](https://github.com/withcoral/coral/issues/2504)) ([6cffed0](https://github.com/withcoral/coral/commit/6cffed0da46a057c70e9eea13cba733c7f5aa6ef))
* **reef:** show your recent activity summary on the workspace overview ([#2574](https://github.com/withcoral/coral/issues/2574)) ([0d1dba5](https://github.com/withcoral/coral/commit/0d1dba51ba3afc17476d8d2d7a7737b6b42d9e16))
* **reef:** title list pages in their toolbar, with the main action beside it ([#2525](https://github.com/withcoral/coral/issues/2525)) ([fd44b72](https://github.com/withcoral/coral/commit/fd44b725871fa2044cac69d7eaadaa5d6f9db9cd))
* **reef:** UI tweaks to provider's page ([#2566](https://github.com/withcoral/coral/issues/2566)) ([62204ca](https://github.com/withcoral/coral/commit/62204cadd7b9c94c8490b2c3848f9a92b154586d))
* **reef:** unify Activity detail panels and action reviews ([#2544](https://github.com/withcoral/coral/issues/2544)) ([409d062](https://github.com/withcoral/coral/commit/409d062e2e448b5e4a361c626f2a41758dd523b6))
* return only declared successes from Operation calls ([#2517](https://github.com/withcoral/coral/issues/2517)) ([0270bf1](https://github.com/withcoral/coral/commit/0270bf11c7c3ac9fec63072591229ebab6585894))
* **run:** enforce the Fan-out Limit inside the Run Owner ([#2571](https://github.com/withcoral/coral/issues/2571)) ([cb53419](https://github.com/withcoral/coral/commit/cb53419ecc840162a4daff6753fdc8870533d796))
* **run:** introduce the Run Owner for Program requests ([#2524](https://github.com/withcoral/coral/issues/2524)) ([245d19d](https://github.com/withcoral/coral/commit/245d19dd74f0801e9d9fcc876a8d8d4f3bd977cc))
* **run:** let coral.workspace.createProvider configure and publish the Provider itself ([#2352](https://github.com/withcoral/coral/issues/2352)) ([088faaf](https://github.com/withcoral/coral/commit/088faaf18adb0b18bf41d33ea676a4a9f5f5697a))
* **run:** let createProvider configure sign-in and link to Reef's sign-in step ([#2353](https://github.com/withcoral/coral/issues/2353)) ([8d5495c](https://github.com/withcoral/coral/commit/8d5495cb56c15693cec8713445f150b235c0966c))
* **run:** list a workspace's providers with coral.workspace.listProviders ([#2374](https://github.com/withcoral/coral/issues/2374)) ([179c43a](https://github.com/withcoral/coral/commit/179c43ac822138ae9a4116510a55a919b0977e3f))
* **run:** make the Run Owner survive uncertain commits and lost leases ([#2541](https://github.com/withcoral/coral/issues/2541)) ([3a1fad1](https://github.com/withcoral/coral/commit/3a1fad1ad6e654173a84d1a7a924daa32574f8ef))
* **run:** name Tasks and Runs with four-word identifiers ([#2558](https://github.com/withcoral/coral/issues/2558)) ([c82259a](https://github.com/withcoral/coral/commit/c82259a32b6df5d9027853701f2a03b0be786d72))
* **run:** prepare a Provider from a Program with coral.workspace.createProvider ([#2351](https://github.com/withcoral/coral/issues/2351)) ([e7e56fd](https://github.com/withcoral/coral/commit/e7e56fd59ef3d75a74c9c3d86ea46c2ce4164375))
* **run:** reshape the Dispatch Fence into one batched check per chunk commit ([#2550](https://github.com/withcoral/coral/issues/2550)) ([120c9d3](https://github.com/withcoral/coral/commit/120c9d30f8ed1c2020132d9c9711aefc0421b372))
* **run:** route approval decisions and cancellation through the Run Owner ([#2577](https://github.com/withcoral/coral/issues/2577)) ([77bcbf5](https://github.com/withcoral/coral/commit/77bcbf5811fada931c9f312f497aed84e85bc677))
* **run:** summarize your recent activity in a Workspace ([#2573](https://github.com/withcoral/coral/issues/2573)) ([bf4c75e](https://github.com/withcoral/coral/commit/bf4c75e63941a13e730910a41ce6553bca409116))
* **search:** show a Saved Function's result fields in its signature line ([#2522](https://github.com/withcoral/coral/issues/2522)) ([41365f6](https://github.com/withcoral/coral/commit/41365f6fe65b75da28f90c365c0ec04c84aa7c1e))
* **search:** trace each reconcile pass and its steps ([#2456](https://github.com/withcoral/coral/issues/2456)) ([0594094](https://github.com/withcoral/coral/commit/05940948d06b774d33df89afe258996f9c302209))
* **ui:** add option to create a correctly-configured Slack app during Slack provider setup ([#2585](https://github.com/withcoral/coral/issues/2585)) ([8c3a883](https://github.com/withcoral/coral/commit/8c3a8836dce307a953b50f73fda4394d3585dd35))
* **ui:** move Add provider to the providers toolbar ([#2591](https://github.com/withcoral/coral/issues/2591)) ([e1ee4cb](https://github.com/withcoral/coral/commit/e1ee4cbe70ade525468a9404f04aacacafdcfe33))


### Bug Fixes

* **app:** sweep device authorization leases every 15 s ([#2452](https://github.com/withcoral/coral/issues/2452)) ([1a4e4ae](https://github.com/withcoral/coral/commit/1a4e4ae5d05e841862bd7d1910e54148c1b02cce))
* **auth:** drop the unverified client name note from the approval page ([#2578](https://github.com/withcoral/coral/issues/2578)) ([ddf5aa4](https://github.com/withcoral/coral/commit/ddf5aa437ace28b16d0145ec0f8bf5bf205ab3e0))
* **catalog:** derive each Built-in Operation's contract from the types Coral parses ([#2582](https://github.com/withcoral/coral/issues/2582)) ([534e636](https://github.com/withcoral/coral/commit/534e6367cbece73341c78bef2c7ebca7c9572108))
* **catalog:** import OpenAPI Providers whose Operations request different OAuth scopes ([#2401](https://github.com/withcoral/coral/issues/2401)) ([3acfe55](https://github.com/withcoral/coral/commit/3acfe5538a34842a6a088ffdbee3808f8c79702b))
* **catalog:** keep keyword names in Operation Call Paths ([#2506](https://github.com/withcoral/coral/issues/2506)) ([b20795b](https://github.com/withcoral/coral/commit/b20795b2a71e2b5c5ba6b9c617a568e524ffef96))
* **catalog:** never make an Operation unavailable for search material ([#2465](https://github.com/withcoral/coral/issues/2465)) ([f83c909](https://github.com/withcoral/coral/commit/f83c909b667ff99cecb929006c11d768164a9922))
* **catalog:** stop rejecting createProvider request headers by name ([#2589](https://github.com/withcoral/coral/issues/2589)) ([39e54b9](https://github.com/withcoral/coral/commit/39e54b99a99761ca56b076d340836537a3040688))
* **provider:** ask for an OAuth client ID when Coral cannot register one ([#2580](https://github.com/withcoral/coral/issues/2580)) ([baefe9e](https://github.com/withcoral/coral/commit/baefe9ed7f04867fc96c27ee55814167e44274b6))
* **provider:** bind each Setup to its starter and hide Coral from Members ([#2480](https://github.com/withcoral/coral/issues/2480)) ([6011a64](https://github.com/withcoral/coral/commit/6011a6457c4c836c9c90348a7453914aec24ff1e))
* **reef:** align the catalog table with the first rail entry ([#2484](https://github.com/withcoral/coral/issues/2484)) ([fb59758](https://github.com/withcoral/coral/commit/fb597588cddac3bb246515b5f8efcf6546da83c4))
* **reef:** calm the Activity badge and keep it while the stream reconnects ([#2468](https://github.com/withcoral/coral/issues/2468)) ([1b66639](https://github.com/withcoral/coral/commit/1b666397fd671439eac1e009e48c18aba567713d))
* **reef:** frame the providers table again and lower the top bar ([#2472](https://github.com/withcoral/coral/issues/2472)) ([87e41ee](https://github.com/withcoral/coral/commit/87e41eedb5dd96084877ded39c1492d612dd04e5))
* **reef:** pin third-party recipe OpenAPI documents to a commit ([#2510](https://github.com/withcoral/coral/issues/2510)) ([b4e9280](https://github.com/withcoral/coral/commit/b4e9280830590d56bdab4a8104acdc1edde0eab2))
* **reef:** replace loose help text with info tips and banners ([#2461](https://github.com/withcoral/coral/issues/2461)) ([695500a](https://github.com/withcoral/coral/commit/695500a4e6207f1f2dd7cf18f774d276cfe98f49))
* **reef:** round the page's corners beside the sidebar ([#2503](https://github.com/withcoral/coral/issues/2503)) ([a1fef64](https://github.com/withcoral/coral/commit/a1fef6498be0a35ce2493c237241ffa081876041))
* **reef:** shorten OAuth scope chips that share a URL prefix ([#2455](https://github.com/withcoral/coral/issues/2455)) ([5ae67ec](https://github.com/withcoral/coral/commit/5ae67ec6294ac25f5b45b3b91d1c0c99d9878e9e))
* **reef:** suggest a provider's namespace from its document name, not its host ([#2565](https://github.com/withcoral/coral/issues/2565)) ([8d77893](https://github.com/withcoral/coral/commit/8d778932bf1a6518f5fa51f5f9e337086f0c14e2))
* **run:** name every argument to correct in an invalid_input failure ([#2354](https://github.com/withcoral/coral/issues/2354)) ([07bd727](https://github.com/withcoral/coral/commit/07bd727e5bb9ad8a63d93731ac22e8634a3ab09d))
* **run:** reject a credential beside createProvider's bearer method and report unreachable sources as upstream_incomplete ([#2542](https://github.com/withcoral/coral/issues/2542)) ([590eab7](https://github.com/withcoral/coral/commit/590eab758efac10f36ab57444dc54e8052d158b5))
* **run:** report an MCP JSON-RPC rejection as invalid_input or upstream_rejected ([#2402](https://github.com/withcoral/coral/issues/2402)) ([749770b](https://github.com/withcoral/coral/commit/749770b4ccb41d58d7cb9eb633f0035be94a26f7))
* **search:** load each Generation's schema graph once per search ([#2448](https://github.com/withcoral/coral/issues/2448)) ([445d945](https://github.com/withcoral/coral/commit/445d94569105087c42586756c12be1019883c63e))
* **search:** retry a failed Saved Function only after one interval ([#2460](https://github.com/withcoral/coral/issues/2460)) ([a61ab3a](https://github.com/withcoral/coral/commit/a61ab3aa0ed6073a810d46de33dd68ace382a546))
* **search:** return no hits for a query without a letter or digit ([#2561](https://github.com/withcoral/coral/issues/2561)) ([bb0a4f0](https://github.com/withcoral/coral/commit/bb0a4f0e96599089a349f47e02f70760858d25ad))
* **search:** start the write limit at the lock and build rows before the write ([#2575](https://github.com/withcoral/coral/issues/2575)) ([06ad55d](https://github.com/withcoral/coral/commit/06ad55df2bbe98814088ab8bad65c9e6b9593b8d))
* **search:** stop a self-referential Promise result from overflowing the stack ([#2543](https://github.com/withcoral/coral/issues/2543)) ([1d4f257](https://github.com/withcoral/coral/commit/1d4f2573ac67caa3d0a17314984a09edd9dcd6a0))
* **search:** stop retrying an index write that fails the same way every time ([#2548](https://github.com/withcoral/coral/issues/2548)) ([e3b6d15](https://github.com/withcoral/coral/commit/e3b6d15f708ead860083a541811f1491dc4a01bc))


### Performance Improvements

* **catalog:** dedup credential destinations once per build, not per Operation ([#2555](https://github.com/withcoral/coral/issues/2555)) ([0afbcf5](https://github.com/withcoral/coral/commit/0afbcf5742b9ea071482ef7e582beb9a38bd688d))
* **catalog:** project each named TypeScript type once per Provider ([#2443](https://github.com/withcoral/coral/issues/2443)) ([153c273](https://github.com/withcoral/coral/commit/153c273c03cd90ab3daeb1f7e61cb3d2f1ddf7f0))
* **search:** drop schema text from the phrase test ([#2559](https://github.com/withcoral/coral/issues/2559)) ([cfdbafa](https://github.com/withcoral/coral/commit/cfdbafacfd0ebb8d157ae63a303dc63ba15c8aa3))
* **search:** index each word of schema text once ([#2547](https://github.com/withcoral/coral/issues/2547)) ([d1123fb](https://github.com/withcoral/coral/commit/d1123fb799bb43319ce026af83dccfbe78d5460c))
* **search:** prepare search entries in the indexer after commit ([#2467](https://github.com/withcoral/coral/issues/2467)) ([1ab6765](https://github.com/withcoral/coral/commit/1ab67651d9c3d3dbefbd03d1f9c7cde31cffe1b4))
* **search:** recount only Workspaces whose rows changed ([#2457](https://github.com/withcoral/coral/issues/2457)) ([777cfb3](https://github.com/withcoral/coral/commit/777cfb335a457ef1ae9306f1ae8d6c2f1dd667e4))
* **search:** skip unchanged rows when an index write runs again ([#2459](https://github.com/withcoral/coral/issues/2459)) ([43b5188](https://github.com/withcoral/coral/commit/43b518821a3344e896e0c809d8b3632c896b935e))
* **search:** write only the statistics rows that changed ([#2458](https://github.com/withcoral/coral/issues/2458)) ([8e2832c](https://github.com/withcoral/coral/commit/8e2832cc465a192035281ec20d12617dd0d6687d))

## [1.1.0](https://github.com/withcoral/coral/compare/v1.0.0...v1.1.0) (2026-10-15)


### Features

* **policy:** enable safe HTTP methods by default ([#2439](https://github.com/withcoral/coral/issues/2439)) ([4f9ea9c](https://github.com/withcoral/coral/commit/4f9ea9c897dcb5db20b9031146cda8aff36810f7))
* **reef:** archive and restore workspaces from the sidebar ([#2403](https://github.com/withcoral/coral/issues/2403)) ([5e02944](https://github.com/withcoral/coral/commit/5e02944a6f4ea373cca918ece1a71abb47f58013))
* **reef:** connect your account from a provider's settings ([#2364](https://github.com/withcoral/coral/issues/2364)) ([3d9ca44](https://github.com/withcoral/coral/commit/3d9ca44879bd8f385b0d8fbf9f984fc148457bb8))
* **reef:** delete a saved function from its drawer ([#2367](https://github.com/withcoral/coral/issues/2367)) ([c8ebee5](https://github.com/withcoral/coral/commit/c8ebee51ef5bbd4afd8bd65d747b6e6f91062481))
* **reef:** drive Activity records and their detail from the keyboard ([#2376](https://github.com/withcoral/coral/issues/2376)) ([e6d9d7f](https://github.com/withcoral/coral/commit/e6d9d7f95594a57ccd98edeea99c3cb2ec484d48))
* **reef:** filter the Agents and Members tables with one shared filter menu ([#2331](https://github.com/withcoral/coral/issues/2331)) ([db09bbc](https://github.com/withcoral/coral/commit/db09bbc4d1015e3afa61e93d37c23af3f65cbe10))
* **reef:** filter the organization workspaces table and assign several owners at once ([#2405](https://github.com/withcoral/coral/issues/2405)) ([9738fd7](https://github.com/withcoral/coral/commit/9738fd7e6046077dd5138faf2871a212cb24594c))
* **reef:** keep the Activity detail open while you pick another record ([#2375](https://github.com/withcoral/coral/issues/2375)) ([4979c38](https://github.com/withcoral/coral/commit/4979c386569abec830a24ba25c689cb5b8ab719f))
* **reef:** save provider settings changes in place ([#2360](https://github.com/withcoral/coral/issues/2360)) ([b084c9d](https://github.com/withcoral/coral/commit/b084c9d67608ce55231e5a553eaec9fcb6112186))
* **reef:** show your account as a settings page with clickable account rows ([#2330](https://github.com/withcoral/coral/issues/2330)) ([4a9e1cb](https://github.com/withcoral/coral/commit/4a9e1cbe6647a1332872ca278ee94baacf72b533))
* **reef:** start an expired provider setup again in one click ([#2368](https://github.com/withcoral/coral/issues/2368)) ([5bc48c5](https://github.com/withcoral/coral/commit/5bc48c5bd71b007797bbc3cfecfb8c0d2a3570e1))


### Bug Fixes

* **catalog:** ignore nullable outside OpenAPI 3.0 ([#2442](https://github.com/withcoral/coral/issues/2442)) ([e939b80](https://github.com/withcoral/coral/commit/e939b8035867091ed4aec804634820814449a255))
* **catalog:** project OpenAPI status ranges as named types ([#2425](https://github.com/withcoral/coral/issues/2425)) ([13dbb0a](https://github.com/withcoral/coral/commit/13dbb0a4762ae83725e988f9ddfb165f35027307))
* **reef:** list people who share a name or email as separate choices ([#2437](https://github.com/withcoral/coral/issues/2437)) ([6f219a0](https://github.com/withcoral/coral/commit/6f219a0c63f849c986237026763d59a05b221c24))
* **reef:** stop narrating what Coral does in interface copy ([#2332](https://github.com/withcoral/coral/issues/2332)) ([e74a2e0](https://github.com/withcoral/coral/commit/e74a2e0b8a127b506852e919f1e17ff61064fe41))
* **run:** make wait without a cursor wait for new events ([#2410](https://github.com/withcoral/coral/issues/2410)) ([1832e93](https://github.com/withcoral/coral/commit/1832e937bd94aa3cb43f9755fc72e78df5ad74cf))
* **v8:** declare console for Program type checking ([#2371](https://github.com/withcoral/coral/issues/2371)) ([dddcb7c](https://github.com/withcoral/coral/commit/dddcb7c45808880465812f5573fe701953f249b2))


### Performance Improvements

* **mcp:** trim tool descriptions to cut agent context cost ([#2370](https://github.com/withcoral/coral/issues/2370)) ([09790e1](https://github.com/withcoral/coral/commit/09790e155361244c4dedd704d7fb28be399f2da9))
* **search:** drop match evidence and default values from search hits ([#2408](https://github.com/withcoral/coral/issues/2408)) ([fb56642](https://github.com/withcoral/coral/commit/fb566423cac625ebd77406f488d66e81822161b8))

## [1.0.0](https://github.com/withcoral/coral/compare/v1.0.0-beta.11...v1.0.0) (2026-10-12)


### ⚠ BREAKING CHANGES

* release Coral v1 ([#2321](https://github.com/withcoral/coral/issues/2321))

### Features

* release Coral v1 ([#2321](https://github.com/withcoral/coral/issues/2321)) ([24daeff](https://github.com/withcoral/coral/commit/24daeff0eebdf304ed28ed569be2b3c107c203a2))

## 1.0.0-beta.11 (2026-10-09)

### Features

* **recipes:** expand provider catalog with official sources
* **reef:** drive the operations table from the keyboard and filter it by policy
* **reef:** group catalog recipes by service with MCP and API buttons
* **reef:** name account outcomes by when you connect, and keep step actions in view
* **reef:** polish the providers page UI/UX
* **search:** score name and title matches apart from the body on SQLite

### Bug Fixes

* **auth:** scope the web client's consent skip to its login callback
* **catalog:** accept blank OpenAPI response descriptions
* **provider:** prefer Dynamic Client Registration when the metadata document resolves to non-public addresses
* **reef:** bind hosted session and CSRF cookies to Reef's host
* **reef:** name the outbound settings when Coral rejects a provider address
* **release:** tag images only when the whole release ships
* **task:** total a Task's context impact from its measured children

### Performance Improvements

* **catalog:** declare the HTTP result wrapper once per declaration
* **search:** abridge describe results to their required parts and a 2 KB budget

## 1.0.0-beta.10 (2026-10-06)

### Features

* **search:** improve phrase and Postgres word ranking, and make the Provider filter safe

### Bug Fixes

* **release:** read Windows signatures in the release job

## 1.0.0-beta.9 (2026-10-06)

### Features

* read the credential encryption key from a configured environment variable
* **reef:** confirm successful changes with a toast, not a banner
* **reef:** hide people management and describe accounts for you and your agents in a local deployment
* **workspace:** take Workspace authority only from a Workspace Membership

### Bug Fixes

* **desktop:** keep Coral running until Quit Completely, and out of the Dock with no window
* **reef:** bound Activity stream lifetime so proxy-stranded streams end
* **reef:** load the activity records a reader scrolls to before the first live snapshot
* **reef:** stop the GitHub MCP recipe implying OAuth scopes
* **upstream:** keep HTTP Operation path arguments within the declared path

## 1.0.0-beta.8 (2026-10-06)

### Features

* **mcp:** tell agents to save multi-Operation Programs as Saved Functions
* **reef:** add several workspace members at once from an organization picker
* **reef:** always show the overview's MCP setup

### Bug Fixes

* **reef:** stop the GitHub recipe implying OAuth scopes

## 1.0.0-beta.7 (2026-10-05)

### ⚠ BREAKING CHANGES

* **docker:** CORAL_SEED_CONFIG is removed. Set CORAL_CONFIG instead; it replaces config.toml on every start rather than only the first.

### Features

* **docker:** launch the SQL-free runtime and Reef in Docker
* **docker:** replace CORAL_SEED_CONFIG with CORAL_CONFIG
* **reef:** show the overview's MCP setup until your first call, with Claude Code sign-in
* **reef:** split an Agent's page, connect its MCP client, and hand off keys in one dialog

### Bug Fixes

* **reef:** restore the green alpha scales so light success text is readable
* **reef:** set light GreenAlpha step 6 to Radix's 32.16% opacity
* **v8:** type the coral host root during Saved Function authoring

## 1.0.0-beta.6 (2026-10-04)

### Features

* **desktop:** badge the Dock icon while an update waits to install

## 1.0.0-beta.5 (2026-10-04)

### Bug Fixes

* **desktop:** name Coral as the app's author and copyright holder

## 1.0.0-beta.4 (2026-10-04)

### Features

* **desktop:** download updates in the background, install on restart or quit

## 1.0.0-beta.3 (2026-10-04)

### Bug Fixes

* **desktop:** runtime JIT on macOS, and no show() on a closing window

## 1.0.0-beta.2 (2026-10-04)

### Bug Fixes

* **release:** validate the tag without fetching

## 1.0.0-beta.1 (2026-10-04)

### Features

* **desktop:** release signed, auto-updating builds

### Bug Fixes

* **release:** run release-please, and keep releases and downloads apart
