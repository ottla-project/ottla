# TODO

단계 정의는 `plan.md`. 완료하면 체크.

## 작업 규칙
- 단위 작업마다 커밋하면서 진행한다 (빌드·테스트 통과 상태로).

## 남은 것

계획한 기능은 모두 구현됨. 아래는 검증·공개 준비·알려진 공백.

### 공개 준비
- [x] README
- [x] LICENSE 파일 (Apache-2.0)
- [x] 원격 저장소: https://github.com/ottla-project/ottla (2026-12-16). 보안 설정·브랜치 규칙·`release` 환경까지 teams4j와 같게. CI에서 브라우저 테스트(세 엔진)도 돎
- [x] 릴리스 워크플로(`release.yml`, 절차는 `RELEASING.md`): 바이너리 3종·이미지·차트, SLSA provenance(L3 구성, teams4j와 같은 `slsa-framework/actions`), SBOM, 서드파티 고지, draft 릴리스. 수동 실행은 리허설(게시 없음). 실제 실행은 원격 저장소가 생긴 뒤
- [x] 릴리스 리허설(수동 실행): 바이너리 3종·이미지·차트·SLSA 서명까지 성공
- [x] `v0.1.0` 공개 (2026-12-16): 로그인 없이 릴리스 파일·이미지를 받아 실행, 차트 내려받기, 릴리스 파일·이미지의 provenance를 `slsa-verifier`로 확인
- [x] `v0.1.1` 공개 (2026-12-17): 공개된 차트 0.1.0의 파드가 안 뜨던 것 수정. 공개된 차트를 kind에 설치해 Ready 확인, README의 Kubernetes 설치를 OCI 차트로
- [x] CI에 kind로 차트 설치 확인 추가 (위 문제를 잡지 못했음): `image` 작업이 빌드한 이미지로 설치
- [x] `pbkdf2` 0.13은 `sha2` 0.11과 함께 올려야 함 (Dependabot #6)
- [x] TLS 프로바이더를 aws-lc-rs로 고정: `ring`과 함께 켜져 `ldaps://` 로그인이 panic하던 것 수정, PQC 키 교환(X25519MLKEM768) 우선. OpenSSL 3.5 서버로 Kafka·HTTPS·LDAPS의 ClientHello 확인
- [x] Helm 차트 게시: 릴리스 워크플로가 `oci://ghcr.io/<owner>/charts`로 push, 기본 이미지를 GHCR 이미지로 바꿔 패키징 (미실행)
- [x] rustfmt: `rustfmt.toml`(`max_width = 200`, `use_small_heuristics = "Max"` — 기존 코드와 차이가 가장 작은 설정)로 일괄 포맷, CI에 `cargo fmt --all --check`

### 타입 클라이언트 남은 것
- [ ] 메시지 SSE(`streamMessages`, `streamMultiMessages`): 서버에 이벤트 enum(message·progress·done·error·end)을 스키마로 두고 생성 클라이언트로 전환, 손으로 쓴 `MessagesDone` 제거. 지금은 `EventSource`와 직접 만든 URL
- [ ] CSV 내보내기 href도 생성 클라이언트의 `buildUrl`로
- [ ] Cruise Control 응답(state·tasks·rebalance)이 `unknown`이라 화면에서 캐스팅: 설명용 타입 추가
- [ ] serde 선택값을 `string` 신호로 들고 있어 `Serde`로 캐스팅: 신호 타입을 `Serde`로

### 로컬에서 가능한 검증
- [ ] MCP 도구별 성공 경로 테스트: 실제 Kafka·Schema Registry 또는 mock 필요 (힌트·쓰기 차단·RBAC·필수 인자는 `mcp.rs`에서 테스트함)
- [x] Helm 차트 클러스터 설치 (kind): 파드 Ready(`/healthz`), 서비스 응답, `existingSecret`의 값으로 `${NAME}` 치환, 설정 변경 시 재배포(checksum). Ingress는 템플릿만 확인
- [x] 파티션 재할당의 실제 이동 (Kafka 4.1 브로커 3대, 200 MB 파티션): 스로틀 건 상태에서 진행 목록(adding·removing)과 취소, 스로틀 없이 `[2]` → `[1,3]` 이동 완료(로그 디렉터리에 반영), 순서 변경 뒤 선호 리더 선출
- [x] 실제 MCP 클라이언트로 OAuth 전체 흐름: MCP TS SDK 1.32.2 클라이언트 + Keycloak 26.4. 401의 `resource_metadata` → 인가 서버 발견 → 동적 클라이언트 등록 → PKCE 로그인(`resource` 포함, Playwright) → 토큰 → `tools/list`·`list_topics`(RBAC 적용). Keycloak은 자가 등록 클라이언트에 `basic` 스코프만 주므로 거기에 audience 매퍼가 필요(없으면 aud가 없어 401 — 올바른 거절)
- [x] MM2 serde를 실제 MM2 토픽으로 (cp-kafka-connect 7.9의 MirrorHeartbeat·Source·Checkpoint 커넥터가 쓴 `heartbeats`·`mm2-offset-syncs.*.internal`·`*.checkpoints.internal`의 키·값 해석 확인; heartbeat 커넥터는 ByteArrayConverter여야 원래 형식으로 기록됨)
- [x] SR serde의 Protobuf·JSON Schema·참조를 실제 레지스트리로 (Redpanda 26.3 SR): Protobuf import 참조·메시지 인덱스 `[1]`·중첩 `[1,0]`, JSON Schema `$ref` 참조, Avro 이름 참조 모두 조회·발행 확인

### 보안 감사 run-1 후속 (2026-12-08, `~/security-audit-skill/ottla/run-1`)
리드 43건(모두 수정 전 커밋에서 재현됨, `VALIDATION.md`)과 deferred 단위 2건을 수정함. 남은 것:
- [x] 스키마 id를 읽을 컨텍스트 설정: `schema_registry = { url, context = ".staging" }`. id 조회는 `?subject=:.staging:`, 권한 판정은 그 컨텍스트의 한정 subject로, SR serde 발행은 `:.staging:<topic>-value`의 최신 스키마로. Redpanda SR에서 기본 컨텍스트와 id가 겹치는 스키마로 발행·조회 확인. Settings 표와 클러스터 추가 마법사에도 컨텍스트

### 외부 계정이 필요한 검증
- [ ] 실제 MSK 브로커의 IAM 수락·정책
- [ ] 실제 AD
- [x] 실제 IdP가 서명한 OAUTHBEARER 토큰: Keycloak 26.4 client credentials 토큰을 `token_command`로 받아 Kafka 4.2(`OAuthBearerValidatorCallbackHandler`, JWKS·aud·iss 검증)에 접속·생성·발행·조회. aud가 다른 토큰은 브로커가 거절(502)
- [ ] Cognito·Google·GitHub 로그인

### UI 개선 후보 (2026-12-04 브라우저 점검, 1024×763)
- [x] 페이지별 문서 제목: `<화면> · <클러스터> | ottla`
- [x] 없는 토픽·그룹·클러스터: 제목과 오류만 표시 (탭·동작 버튼·클러스터 메뉴·검색 숨김). 스키마·트랜잭션 상세는 원래 그랬고, 커넥터·브로커 상세도 맞춤 (서비스가 HTML 오류 페이지를 주면 상태 줄만 표시)
- [x] ACLs: authorizer 없는 브로커에서는 안내 문구만 (검색·Create ACL 숨김)
- [x] 메시지 행 펼침의 키보드 접근: Tab으로 포커스, Enter·Space로 펼침 (로그 디렉터리 행도)
- [x] Consumer groups 목록: 검색·타입/상태 필터·페이징 (브라우저에서 처리, 조건은 URL에)
- [x] 메시지 도구줄: 두 줄(읽는 위치·serde / 필터·페이지 크기·Run), serde 선택은 150px 고정, 아래 줄 버튼은 본문 글꼴
- [x] 넘침: Settings의 Clusters 표는 가로 스크롤(부트스트랩은 호스트마다 한 줄), 설정 이름은 점에서 줄바꿈해 Value 열 확보, 배지·체크박스 라벨 줄바꿈 없음
- [x] 설정 값 단위 힌트 (`86400000` → 1 d, 바이트, Long.MAX·retention -1 → no limit), Create topic의 Retention 입력도
- [x] 그래프: 시작 후 두 번째 표본을 5초 뒤에 떠서 "Collecting samples…"가 한 주기(60초) 대신 5초 (첫 표본은 원래 시작 직후)
- [x] 토픽 Overview의 Messages: 라벨 "Messages (by offset)", 표 머리에도 툴팁
- [x] 좁은 화면(720px 이하): 사이드바 대신 상단 Menu 버튼이 모달 `<dialog>` 서랍을 엶(링크 이동·Esc·바깥 탭으로 닫힘), 상단 바의 자동 새로 고침·사용자 이름 숨김, 표·상단 바는 가로 스크롤. 390px e2e(axe 포함)로 확인. 스와이프 제스처는 없음
- [ ] 로그인 화면이 비밀번호 관리자 확장과 충돌하는지 실제 브라우저에서 확인 (자동화 도구에서만 막혔을 수 있음). 마크업은 확인함(`autocomplete="username"`·`current-password`, 실제 `<form>` 제출). 확장 설치·계정이 필요해 사람이 확인

### 구문 강조·편집 검증 (2026-12-04 결정·구현)
- 하이라이터: `@pierre/highlights` 0.6.0 고정(베타), `/core` + JSON·TOML·Protobuf·SQL만 (gzip 37 kB). WASM은 코드 화면을 처음 열 때 로드, 실패하면 색 없이 표시. CEL은 내장 렉서가 없어 강조 생략
- 화면에 입히기: CSS Custom Highlight API. 편집기는 `<textarea>` → `contenteditable="plaintext-only"`
- 검증은 서버의 실제 파서가 판정. 문법 오류는 제출 차단, 스키마 호환성 위반은 경고
- [x] 구문 색 토큰: `DESIGN.md`의 "Syntax", `app.css`의 `--syn-*` (문자열·숫자·키워드·주석; 키는 `ink`, 오류는 `danger` 물결 밑줄)
- [x] 읽기 전용 강조 (`web/src/code.tsx`의 `Code`·`Json`): 메시지 상세(JSON으로 읽힐 때만), 스키마 보기·diff(바뀐 줄은 diff 색 유지), ksql 문장 결과. 렉서는 처음 쓸 때 로드(gzip 37 kB), 20만 자 초과는 생략. 메시지 상세는 브라우저 테스트, 스키마는 Redpanda SR로 확인, ksql 문장 결과(commandStatus)도 cp-ksqldb 7.9로 화면 확인
- [x] 편집기 컴포넌트 `CodeInput`(`contenteditable="plaintext-only"`, Tab은 공백 2칸, `required`·오류 메시지는 숨은 textarea의 폼 검증으로, 오류 범위는 `syn-error` 밑줄): 커넥터 설정, 발행 값·키, 스키마 등록, Settings, ksqlDB 문장. Chromium·Firefox·WebKit e2e 통과(CI도 세 브라우저). Enter는 편집기가 직접 넣음(브라우저마다 끝의 표시용 줄바꿈과 커서를 다르게 다뤄 WebKit은 커서가, Firefox는 줄바꿈이 틀렸음) — 그래서 Enter는 실행 취소 기록에 남지 않음
- [x] JSON 편집: `JSON.parse` 실패 시 제출 차단, 사유는 필드 아래에, 오류 문자에 밑줄(위치는 `jsonErrorAt`이 직접 찾음 — V8은 위치를 자주 생략). 커넥터 설정, 스키마 등록(Avro·JSON Schema), 발행(Schema Registry·Protobuf files serde일 때). 발행 화면만 브라우저 테스트
- [x] 서버 검증: `POST /clusters/{c}/schema-parse`(참조까지 받아 `Parsed::new`), `POST /filter/check`(CEL 컴파일), `POST /clusters/{c}/connect/{connect}/validate`(워커의 `config/validate`, 오류 있는 항목만). 화면: 스키마 등록은 입력이 멈추면 검사해 제출 차단, 필터는 Run 차단, 커넥터는 생성·저장 전에 검증. Redpanda SR·cp-kafka-connect 7.9로 API와 화면(스키마 등록 거절·등록, 커넥터 생성·설정 저장 거절·저장) 확인, 필터는 브라우저 테스트. 호환성 위반 경고는 기존 Check compatibility 버튼 그대로
- [x] Settings: 수정하면 "Save and apply…"가 켜지고, 누르면 Check(파싱 + 클러스터 연결)를 먼저 돌려 통과할 때만 확인 창으로 넘어감(실패는 Check 결과와 같은 자리에 표시, Check 버튼은 미리 보기용으로 유지). 서버의 `PUT /settings/config`도 응답 없는 클러스터가 있으면 400이라 우회 없음. 클러스터 하나가 응답 없으면 무관한 수정도 막힘(그때는 파일 직접 수정) — 불편하면 연결 실패는 경고로 완화. 브라우저 테스트로 확인

### 알려진 공백
- [x] SCRAM 비밀번호 비ASCII 허용: Kafka(`ScramFormatter`)·krafka처럼 SASLprep 없이 UTF-8 그대로 해시. Kafka 4.1에서 한글·악센트 비밀번호로 만든 SHA-256·512 자격을 Java 클라이언트와 ottla(krafka)가 모두 인증
- [x] MCP OAuth의 불투명 토큰·GitHub: `[mcp.oauth] introspect = true`면 JWT가 아닌 토큰을 RFC 7662로 묻고(`[auth.oidc]` 클라이언트로, iss·aud·exp 확인), GitHub 공급자면 `POST /applications/{client_id}/token`으로 이 앱의 토큰인지 확인 후 조직·팀을 그룹으로. 판정은 토큰 해시로 최대 60초 재사용. 모의 서버로만 확인
- [x] ODD 내보내기의 Protobuf 중첩 필드: 첫 메시지의 필드를 참조(import)까지 컴파일해 8단계까지, list·map·enum·Timestamp 매핑 (단위 테스트, 그리고 Redpanda SR의 import 참조 스키마로 실제 ODD Platform에 `value → lines → price → units`까지 확인)
- [x] 메시지 본문 색인 검색: `[message_index]`(SQLite FTS5 trigram 파일). 권한별 결과는 프록시 인증과 form 로그인 사용자 셋으로 확인(각자 읽을 수 있는 토픽만, 보기 권한만이면 0건, 로그인 없으면 401). 토픽마다 파티션별로 이어 읽어 키·값을 색인(토픽 자체 스키마로 디코딩, 마스킹 적용 후), 토픽당 최신 `max_records`만 유지, 토픽 재생성·삭제·대상 제외 시 정리. 상단 검색 결과에 Messages 절(3자 이상 단어 AND, 부분 문자열, 읽기 권한 있는 토픽만, 최신 50건, 일치 부분 강조, 해당 오프셋으로 이동). Kafka 4.1에서 확인: 마스킹된 필드는 검색 안 됨, 한도 초과분 정리
- [x] SR serde의 JSON Schema 발행 검증: `jsonschema`(원격·파일 조회 없음, 참조는 이름으로 등록)로 검사해 위반은 400(경로·사유 5개까지). 컴파일 못 하는 스키마(원격 `$ref` 등)는 읽기만 되고 발행·등록 검사에서 사유 표시. Redpanda SR로 확인

### 다른 Kafka UI에 있고 ottla에 없는 기능 (2026-12-05 조사)

대상: Kafbat UI(API 정의), AKHQ(문서·화면), Redpanda Console(화면·proto), Kpow·Conduktor(문서 목차), Kafdrop·CMAK·StreamsHub Console·Kouncil·Klaw·kaskade·Lenses(README·목차).
ottla 쪽은 코드 검색으로 없음을 확인. 경쟁 제품 쪽은 이름·목차 수준이라 세부 동작은 착수 전에 다시 확인. 괄호는 그 기능이 있는 제품.

#### 토픽
- [x] 토픽 복제(같은 설정으로 새 토픽)·재생성(삭제 후 다시 생성) (Kafbat) — 토픽 상세의 More 메뉴. 복제는 Create 폼을 원본 설정으로 채움(`?clone=`), 재생성은 `POST .../topics/{name}/recreate`(삭제가 끝날 때까지 생성 재시도)
- [x] 복제 계수 변경 전용 동작: 지금은 재할당으로만 가능 (Kafbat) — More → Replication factor: 최소 이동으로 안을 만들어 미리 보고 적용
- [x] 재할당 안 자동 생성: 브로커를 고르면 배치 계산, 여러 토픽 일괄 (CMAK, Redpanda 3단계 마법사) — Brokers → Reassignments → Plan reassignment (`POST .../reassignment-plan`, `PUT .../reassignments`). 토픽 여럿·브로커 선택·RF·균등화. Kafka 4.1 브로커 3대에서 RF 1→2 안을 만들어 적용(브로커마다 레플리카 4·선호 리더 2)
- [x] 레플리카를 다른 로그 디렉터리로 이동 (Kafbat `updateBrokerTopicPartitionLogDir`) — Log dirs의 레플리카 행 Move (`POST .../log-dirs`). 로그 디렉터리 2개인 Kafka 4.1 브로커에서 이동 확인(옛 디렉터리는 `-delete`)
- [x] 활성 프로듀서 상태 (DescribeProducers) (Kafbat) — 토픽의 Producers 탭
- [x] 토픽을 쓰는 커넥터 목록 탭 (Kafbat) — 설정의 `topics`·`topic`·`topics.regex`와 워커의 active topics로 판정. cp-kafka-connect 7.9의 MirrorHeartbeat 커넥터로 `heartbeats` 토픽에서 확인
- [x] 토픽·그룹 상세의 ACL 탭 (AKHQ, Redpanda) — 이름·접두사·`*` 바인딩 표시(읽기 전용)
- [x] 토픽 문서 탭: Git 저장소의 Markdown (Redpanda) — `[[clusters.catalog]] docs`: Markdown 파일 또는 `<topic>.md` 디렉터리(체크아웃한 저장소). Git에서 직접 가져오지는 않음. HTML은 렌더하지 않음
- [x] 목록 일괄 동작: 여러 토픽 삭제·퍼지 (Kafbat, Kpow) — 토픽 목록 체크박스 → Purge·Delete (보이는 행만 선택 유지)
- [x] 목록 CSV 내보내기: 토픽·그룹·브로커·ACL·커넥터 (Kafbat) — 브라우저에서 생성. 토픽은 검색 조건 전체, 나머지는 보이는 목록
- [x] 토픽 목록에 크기 열 (Kafbat, AKHQ) — `GET .../topic-sizes` (로그 디렉터리의 전 레플리카 합)
- [x] 라벨·소유자·설명 같은 토픽 메타데이터, 카탈로그 (Conduktor, Kpow) — `[[clusters.catalog]]`(글롭별 owner·description·labels), 토픽 목록 라벨 필터. 설정 파일로만 정의

#### 메시지
- [x] 여러 토픽 동시 검색·라이브 테일 (AKHQ Tail, Kpow streaming search) — 사이드바 Message search: 이름·`*` 패턴(최대 50개), 시간순 병합. `GET /clusters/{c}/messages?topics=`
- [x] 토픽 간 복사·재처리: 조건에 맞는 레코드를 다른 토픽(다른 클러스터)으로 (AKHQ, Conduktor, Kouncil) — Messages의 Copy to topic…: CEL·파티션·시간 범위, 바이트 그대로 복사, 다른 클러스터 가능. 마스킹된 토픽은 거부. 다른 클러스터로의 복사는 Redpanda → Kafka 4.1로 확인(바이트 동일, `keepTimestamp`로 시각 유지)
- [x] 레코드 다시 발행: 조회한 메시지로 발행 폼 채우기 (Kafbat) — 레코드 상세의 Produce again…
- [x] 레코드 복사·JSON으로 저장 (Kafbat, Redpanda, kaskade) — 상세의 Copy value/key/JSON·Save JSON, 툴바의 Save JSON(불러온 행)
- [x] 필드 투영: 값의 일부 필드만 열로 (Kpow projections) — Columns 메뉴에 값 필드 경로(`user.id, amount`), URL `fields=`. 화면에서만 뽑음(전송량은 그대로)
- [x] 헤더 값으로 토픽을 넘나드는 이벤트 추적 (Kouncil) — Message search의 Header·Header value
- [x] 토픽을 색인해 SQL로 조회 (Conduktor, Lenses, Redpanda) — 토픽 SQL 탭: 최근 N건(최대 10만)을 메모리 SQLite에 올려 SELECT 1개 실행(10초·1,000행 제한, 읽기 전용). 상시 색인은 아님
- [x] 동시 라이브 조회 수 제한 (Conduktor) — 설정 `max_live_reads`(사용자당, 0=무제한)

#### Serde
- [x] CBOR, Smile, XML (Redpanda; Smile은 Kafbat 플러그인) — 읽기·발행 모두. XML은 JSON으로 표시(`@속성`, `#text`)
- [x] AWS Glue Schema Registry (Kafbat, AKHQ, Conduktor) — `glue_schema_registry = { region, registry }`: Glue 스키마를 subject로 보고 목록·버전·등록·호환성 수준·삭제, Glue 헤더(3, 압축, UUID)로 Avro·JSON 발행/조회. 서명은 botocore와 대조, 요청·응답 모양은 botocore 서비스 모델로 검사, 등록·조회·발행·삭제는 moto로 확인. 실제 AWS 계정으로는 미확인. Glue의 Protobuf 메시지 색인과 사전 호환성 검사(Glue에 없음)는 미지원
- [x] Apicurio Registry (Conduktor, StreamsHub, kaskade) — `schema_registry.url`에 Confluent 호환 주소(`/apis/ccompat/v7`). Apicurio 3.0.6으로 목록·등록·호환성·버전 삭제·영구 삭제·SR serde 발행/조회 확인. 그룹·아티팩트 메타데이터 같은 고유 API는 쓰지 않음
- [x] Buf Schema Registry (Redpanda) — `[[clusters.protobuf]]`에 `bsr = { module = "buf.build/acme/events" }`: 설정을 읽을 때 BSR 리플렉션 API에서 디스크립터를 받아 "Protobuf (files)" serde로 발행/조회. buf.build의 공개 모듈로 실제 확인, 비공개 모듈(토큰)은 흉내 낸 서버로만 확인. 메시지 이름은 설정에서 정함(Redpanda의 `buf.registry.*` 헤더는 읽지 않음)
- [x] String 인코딩 지정, Hex 구분자·대소문자 (Kafbat) — Serde options 메뉴, `encoding`·`hexUpper`·`hexSep`
- [x] WASM serde로 발행: 지금은 읽기 전용 — 플러그인이 `encode(ptr, len, is_key)`를 내보내면 발행에도 사용. 예제(`examples/wasm-serde`)에 추가

#### 컨슈머 그룹
- [x] 오프셋 리셋 미리 보기(dry run) (StreamsHub, kaskade) — Reset offsets 탭의 Preview, API `dryRun`
- [x] 멤버 내보내기 (Conduktor "manage group membership" — 범위 확인 필요) — Members 탭 Export CSV (멤버 강제 제거는 아님)

#### 스키마
- [x] 스키마 컨텍스트 (Redpanda) — 컨텍스트가 둘 이상이면 목록에 선택 상자, `GET /schema-contexts`. Redpanda SR의 `.staging` 컨텍스트로 선택·URL·목록 확인
- [x] 소프트 삭제 선택: 지금은 항상 영구 삭제 (Redpanda) — Delete subject에 Delete permanently 체크(기본은 소프트 삭제)

#### Kafka Connect·ksqlDB
- [x] 커넥터 오프셋 조회·리셋 (Kafbat) — Offsets 탭; 리셋은 STOPPED일 때만
- [x] 실패한 태스크만 재시작 (Kafbat) — Restart failed (`onlyFailed=true`)
- [x] 커넥터 설정 폼: 플러그인의 설정 정의로 입력란 생성 (Redpanda) — Create connector에서 플러그인을 고르면 필수·HIGH 설정 입력란, JSON과 양방향
- [x] ksqlDB 스트림·테이블·쿼리 목록 화면: 지금은 문장 실행만 (Kafbat, AKHQ) — Streams·Tables·Queries 탭, 쿼리 Terminate

#### ACL·사용자
- [x] ACL 묶음 생성: 컨슈머·프로듀서·Streams 앱용 (Kafbat) — Create for a client…: 컨슈머·프로듀서·Streams
- [x] ACL CSV 내보내기·동기화 (Kafbat) — Sync from CSV…: 변경 미리 보기 후 적용, 파일에 없는 바인딩 삭제는 선택. `POST /acl-sync`
- [x] 주체(서비스 계정)별 ACL 보기 (Redpanda, Conduktor) — ACLs의 Principals 탭

#### 클러스터·브로커
- [x] 브로커별 파티션·리더 쏠림(skew) (Kafbat) — Brokers 목록의 Replicas·Leaders 열 (`GET .../broker-load`)
- [x] KRaft 쿼럼 상태, finalized feature 보기 — Brokers의 KRaft quorum·Features 탭
- [x] 상태 점검·권고: 복제·보존 설정 위험, 빈 토픽·오래된 토픽 (Kpow Signals, Conduktor Insights) — 사이드바 Health: 오프라인·ISR 부족·RF 1·min.insync.replicas·unclean election·빈 토픽·멈춘 토픽(6시간 이상, 서버가 본 범위). 설정 검사는 내부 토픽 제외 200개까지
- [x] 클라이언트 메트릭 (KIP-714) (Conduktor) — Brokers → Client metrics: 구독 목록·생성·설정·삭제(Kafka 4.1에서 확인). 수집된 메트릭 자체는 브로커의 ClientTelemetry 리포터 몫이라 보여 주지 않음
- [x] Cruise Control 연동 리밸런스 (CMAK 계열, Kafbat 로드맵) — `cruise_control = { url }`: Brokers → Rebalance에서 상태·제안 미리보기(목표 지정)·실행·중단·최근 요청. 202 뒤 User-Task-ID로 다시 묻는 흐름까지 모의 서버로 확인. 실제 Cruise Control(Strimzi 이미지의 CC 3.1 + 메트릭 리포터, Kafka 4.3.2 브로커 3대)로 상태·미리 보기(이동 3건)·실행(완료)·작업 목록 확인, 하드 목표를 빼면 CC의 거절 사유가 그대로 보임
- [x] Prometheus 서버에 PromQL로 묻는 그래프: `plan.md`에 있었으나 자체 표본으로 대체함 (Kafbat) — `[clusters.prometheus]` + `graphs`, Metrics 화면 아래. 그래프당 8개 시리즈까지
- [x] 화면 자동 새로 고침 주기 (Kafbat) — 상단 Auto refresh(5·10·30·60초, 탭이 보일 때만). `useReload`를 쓰는 화면만 따라감

#### 알림
- [x] 알림 규칙(lag·브로커·토픽)과 Slack·Teams·웹훅 전송 (Conduktor, Lenses) — `[[alerts]]`(group_lag·under_replicated·offline_partitions·brokers_below), 시작·해소 시 웹훅, Alerts 화면. 로컬 수신기로만 확인(실제 Slack·Teams 미검증). 규칙은 설정 파일로만 정의
- [x] 감사 이벤트 웹훅 (Kpow) — `[audit] webhook`

#### 인증·접근
- [x] 리버스 프록시 헤더 인증, 외부 발급 JWT 위임 (AKHQ, Conduktor) — `[auth] type = "proxy"`; JWT는 `[mcp.oauth] api = true`로 REST API에도 허용(Keycloak 26.4의 password grant 토큰으로 확인: 수락, 없음·변조 401)
- [x] 외부 서비스로 역할 조회 (AKHQ external) — `[auth] groups_url`: 로그인 때 그룹을 더 받아 `group:` 주체로 매칭
- [x] 클러스터 단위 읽기 전용 스위치 (Kafbat, AKHQ) — `[[clusters]] read_only = true`, 상단에 Read-only 표시
- [x] 기한 있는 임시 권한 (Kpow) — `[[roles]] expires = "…Z"`
- [x] 감사 로그 조회 화면: 지금은 콘솔·토픽으로만 남김 (Kpow, Conduktor) — Audit log: 메모리의 최근 5,000건, 검색·거부만 보기·CSV. 재시작하면 비워짐
- [x] GCP·Azure IAM 전용 설정 (Kafbat) — `sasl = { mechanism = "gcp-iam" }`(메타데이터 서버 또는 서비스 계정 키), `"azure-iam"`(앱 등록·워크로드 ID·관리 ID). 토큰은 만료 직전까지 재사용. 각 토큰 엔드포인트를 흉내 낸 서버로 요청 모양·서명을 확인, 실제 GCP·Azure 브로커로는 미확인

#### 운영·배포
- [x] 하위 경로(base path)에서 제공 (Kafbat, AKHQ) — `base_path = "/ottla"`: 서버 전체가 그 아래로 옮겨지고(`/healthz`는 루트에도), 화면은 `<base>`에서 접두사를 읽어 링크·API·이동에 붙임. e2e로 확인. 바꾸려면 재시작
- [x] 마법사에서 인증서 파일 업로드 (Kafbat) — Add cluster에서 CA·클라이언트 인증서·키(PEM) 업로드 → 설정 파일 옆 `certs/`에 0600으로 저장, 경로 자동 입력. `dynamic_config`와 설정 관리자 권한 필요
- [x] 선언형 적용(apply)·Terraform (Conduktor) — `ottla apply -f file.toml [--dry-run] [--prune-acls]`: 토픽 생성·파티션 증가·설정, ACL. 파일에 없는 것은 건드리지 않음(ACL은 `--prune-acls`). Terraform 프로바이더는 없음
- [x] 키보드 단축키 안내 (Kpow) — `?`로 목록, `/` 검색, `g` 다음 글자로 이동
- [x] 접근성 자동 점검 (Kpow) — axe(WCAG 2.1 A·AA)를 e2e로 13개 화면에 실행, 지적 2건 수정
- [ ] 실제 스크린 리더(VoiceOver·NVDA)로 점검: 사람이 들어야 해서 미수행. 펼치는 표 행(메시지·여러 토픽 검색·로그 디렉터리)은 첫 칸의 `aria-expanded` 버튼(Details)으로 열고 상태를 알림(행 클릭은 그대로)

#### 범위 밖으로 둔 것
- Redpanda 전용: 데이터 변환, Redpanda Connect 파이프라인, 시크릿 저장소, shadow link, 디버그 번들, 라이선스
- 프록시가 필요한 것: Conduktor Gateway의 암호화·가상 클러스터·트래픽 제어·카오스 테스트
- 거버넌스 제품: 셀프서비스 애플리케이션, 차지백, 파트너 존, 데이터 품질 규칙, Flink, Iceberg

## 화면 기획
- [x] 화면 기획 초안 (`screens.md`), 와이어프레임 (`wireframe/index.html`)
- [x] 디자인 시스템: `DESIGN.md` 채택 (토큰은 `web/src/app.css`)
- [x] 리뷰 반영, 확정 (2026-12-04): 영어·현재 내비게이션 확정, 다크 모드(시스템 + 상단 바 전환)와 트랜잭션 목록·상세 화면 추가. 결정은 `screens.md`의 "확정"

## 0. 검증
- [x] krafka 연결: PLAINTEXT (로컬 Kafka 4.1)
- [x] krafka 연결: SASL PLAIN·SCRAM-SHA-512 (SASL+StandardAuthorizer 컨테이너에서 확인, ACL·SCRAM 관리 포함)
- [x] krafka 연결: TLS·mTLS (`[clusters.tls]`; Kafka 4.1 SSL 리스너 + 클라이언트 인증서로 확인, CA 누락·인증서 누락은 502로 거절)
- [x] OAUTHBEARER(`token`·`token_file`·`token_command`): Kafka 4.2.0의 OAUTHBEARER 리스너(서명 없는 JWT 검증기)에서 세 방식 모두 접속·발행 확인, 만료·형식 오류 토큰은 502. 실제 IdP(Keycloak)가 서명한 토큰은 "외부 계정이 필요한 검증"에서 확인
- [x] MSK IAM(정적 키·환경 변수) 구현. 로컬 검증: TLS 가짜 브로커로 ottla가 실제로 보내는 `AWS_MSK_IAM` 페이로드(환경 변수 `AWS_ACCESS_KEY_ID`·`AWS_SECRET_ACCESS_KEY`·`AWS_SESSION_TOKEN`, SaslHandshake → SaslAuthenticate)를 잡아 botocore `SigV4QueryAuth`(kafka-cluster, 900초)로 재계산한 서명과 일치 확인. **실제 MSK 브로커의 수락과 IAM 정책은 미검증** — AWS 계정이 생기면 확인. floci는 SASL을 강제하지 않아 검증에 못 쓰고, aws-emulator는 MSK 지원을 확인하지 못함
- [x] 그룹 없는 컨슈머로 역방향 조회 (assign + seek)
- [x] SSE 부하, RSS 측정 (release, 50만 건×200 B): CSV 전체 내보내기 113 MB 1.0초, 동시 SSE 30개×1,000건 1.3초, 필터 전체 스캔 1.2초, RSS 유휴 10 MB·최대 26 MB

## 1. 뼈대
- [x] 워크스페이스, crate 구조 (`ottla-kafka`, `ottla-server`)
- [x] CI: GitHub Actions (프론트 빌드, clippy, test, 이미지 빌드). rustfmt 검사는 `rustfmt.toml`을 둔 뒤 추가
- [x] 설정 로더 (`ottla.toml`, `${ENV}` 치환)
- [x] 클러스터 팩토리 (`KafkaBackend` trait, 지연 연결)
- [x] 인증: 비활성, 로그인 폼 (argon2id 고정, 세션 쿠키, `ottla hash-password`)
- [x] RBAC 골격: 권한 모델(리소스 11종), `Access` 추출기, 목록 필터링
- [x] 감사 로그: 콘솔 (`audit` 타깃)
- [x] 감사 로그: 토픽 싱크 (`[audit] cluster, topic`, JSON, 키=사용자)
- [x] OpenAPI 생성, 프론트 타입 생성 파이프라인: 핸들러 타입에서 `schemars`로 OpenAPI 3.1 생성 (`ottla openapi`, `GET /api/openapi.json`, 저장소의 `openapi.json`), `pnpm gen:api`가 Hey API(`web/codegen`, TS 7은 컴파일러 API가 없어 TS 6을 따로 둠)로 `web/src/client`에 operationId별 함수와 타입 생성, 화면은 모두 이 함수로 호출. 라우터·문서·커밋된 파일의 일치는 테스트와 CI가 확인. settings는 타입 구조체, Connect·ksqlDB가 그대로 넘겨주는 응답은 설명용 타입으로 스키마 제공 (cp-kafka-connect·cp-ksqldb-server 7.9의 실제 응답과 대조)
- [x] 프론트 셸: 라우팅, 레이아웃, 목록/상세 공통 컴포넌트
- [x] 폼, 드로어, 확인 대화상자 컴포넌트 (`Field`, `Drawer`, `Confirm`, `useTask`)
- [x] 프론트를 바이너리에 내장 (`rust-embed`)
- [x] 브라우저 테스트: Playwright(`web/e2e`, `pnpm e2e`)가 빌드된 바이너리를 임시 설정(로그인·`dynamic_config`)으로 띄워 로그인·테마·설정 편집·토픽 생성→발행→조회→삭제·사이드바 전 화면을 확인. 브로커는 `$E2E_BOOTSTRAP`(기본 localhost:9092), CI는 Kafka 4.1 서비스 컨테이너. CI 실행은 미확인
- [x] 세션 저장소 영속화 (`auth.session_file`, 토큰 해시만 저장, 0600), API 토큰 (`ottla new-token`, `[[auth.tokens]]`)

## 2. 코어 조회
- [x] 클러스터, 브로커 (기본 정보)
- [x] 토픽 목록(서버 페이징·검색)·상세(파티션)
- [x] 컨슈머 그룹 목록
- [x] 컨슈머 그룹 상세: 오프셋·lag·멤버 (classic, consumer)
- [x] share 그룹 지원: 목록·오프셋·lag·멤버·할당·리셋·오프셋 삭제·그룹 삭제·그룹 설정 (Kafka 4.4.0에서 확인)
  - [x] 테스트 브로커: `ottla-kafka41`(9092)·`ottla-kafka41-sasl`(9093)·`ottla-kafka42`(9095, share.version=1)·`ottla-kafka44`(9094, share.version=2). `ottla-connect`·`ottla-ksql`은 `ottla-redpanda`의 네트워크를 쓴다
  - [x] 멤버·할당: krafka 0.33.0의 `describe_share_groups` (ShareGroupDescribe v1). 미지원 브로커는 멤버 없이 표시
  - [x] lag: 브로커가 주는 share-partition lag(4.3+), 없으면 end − SPSO. 그룹 목록 합계·`/metrics`에 반영
  - [x] `ottla_group_lag_seconds`(#10): SPSO 레코드의 timestamp로 잰 나이, 60초 캐시. 4.2·4.4에서 확인(일부 처리, SPSO 아래 삭제, 마커만 남음, READ 없는 토픽은 샘플 없음)
  - [x] 오프셋 리셋(AlterShareGroupOffsets), 토픽 단위 오프셋 삭제(`DELETE .../groups/{id}/offsets?topic=`, 일반 그룹도), 그룹 삭제
  - [x] 그룹 설정 조회·수정 (`.../groups/{id}/config`, Config 탭; 모든 그룹 타입)
  - [x] `/metrics`(`ottla_group_info`에 `type` 라벨)·MCP·CLI 확인
  - [x] krafka 0.33.0으로 올리고 직접 인코딩한 요청과 `internal` 의존 제거 (https://github.com/hupe1980/krafka/issues/89, 4.4에서 확인)
  - [x] `ottla-kafka42`에서 lag 대체 계산(end − SPSO) 확인: `kafka-share-groups.sh`와 같은 값. 3.9는 호환성 문제가 나올 때
  - [x] 4.2.0에서 확인: 브로커 3대에서 코디네이터 브로커를 내린 뒤에도 같은 lag(코디네이터 1 → 2), SASL PLAIN + ACL에서 권한 없는 사용자는 그룹이 안 보이고 Describe(group·topic) 부여 후 `kafka-share-groups.sh`와 같은 값
- [x] streams 그룹 상세: 토폴로지(Topology 탭)·멤버 태스크(active/standby/warmup, 조정 중 표시)·오프셋·lag. 멤버의 파티션은 active 태스크의 소스 토픽으로 계산 (Kafka 4.4.0 WordCount, `group.protocol=streams`로 확인)
- [x] 토픽 상세의 Consumers 탭, 그룹 목록의 lag 합계 (`group-lags`, 15초 캐시)
- [x] 메타데이터 캐시 (목록 5초 TTL, 사용자 간 공유)
- [x] 변경 시 캐시 무효화 (토픽·그룹 목록, lag)
- [x] 통계 스케줄러: 클러스터별 주기 표본(`[stats] interval_secs`, 기본 60초, 메모리에 하루치), `GET /clusters/{c}/history`

## 3. 메시지
- [x] emitter: Forward, Backward, Tailing (SSE `GET .../messages`, 미리보기 2 KB, 헤더 포함)
- [x] 커서 페이징(`done.cursor`), 역압(상한 64 채널), 연결 끊기면 컨슈머 종료
- [x] 메시지 뷰어: 모드·파티션·seek(offset/time)·페이지 크기, 조건은 URL에 반영, Stop, Load older/newer
- [x] 끝 경계(`toOffset`/`toTimestamp`, forward·backward 공통; 별도 Range 모드 대신)
- [x] 스로틀 (클러스터별 `message_bytes_per_sec`, 읽기 하나당 상한)
- [x] 행 펼침 시 전체 페이로드 요청 (`GET .../messages/{partition}/{offset}`, `truncated`일 때만)
- [x] 컬럼 선택 (브라우저에 저장)
- [x] 가상 스크롤: 메시지 표는 화면 근처 행만 렌더(위아래 여유 20행, 펼친 행의 상세 높이 유지). 브라우저에서 1,000행 중 36–67행만 그려지는 것, 끝까지 스크롤·행 펼침 확인
- [x] emitter 통합 테스트 (krafka `test-broker` FakeBroker)
- [x] CEL 필터 (`filter` 파라미터, `cel` 0.16; 변수 key·value·keyText·valueText·headers·partition·offset·timestamp; 스캔 수 표시)
- [x] 텍스트 포함 검색 단축 입력(`q`), 저장된 필터 (브라우저 localStorage)
- [x] 내장 serde 1차: String, Base64, Hex, Int/UInt 32·64, UUID (`ottla-serde`, `keySerde`/`valueSerde`, 안 맞으면 텍스트로 대체하고 `fallback` 표시)
- [x] 내장 serde 2차: Avro embedded, MessagePack, Protobuf raw, MM2 3종(실제 MM2 토픽으로 확인). 디코더는 전체 바이트를 받고 결과 텍스트를 자른다
- [x] `__consumer_offsets` serde: Kafka 4.1 메시지 정의(`consumer_offsets.json`)로 해석, 값 디코더는 키도 받는다. 로컬 4.1에서 확인
- [x] Protobuf file serde: `[[clusters.protobuf]]`의 `.proto` 파일·메시지 타입으로 조회·발행 (로컬에서 확인)
- [x] CEL 필터가 선택한 serde로 디코딩된 값을 본다 (Avro·Protobuf 필드로 필터 가능)
- [x] 내장 serde 나머지: `__transaction_state`·`__share_group_state`(Kafka 4.1 메시지 정의, `transaction-state`·`share-group-state`), classic 그룹 멤버의 subscription·assignment를 필드로 해석 (4.4에서 확인). 계획의 "Struct"는 Kafka의 Struct 기반 내부 레코드로 해석함
- [x] 데이터 마스킹 (`[[clusters.masking]]`: remove·replace·mask, 필드 이름·토픽 glob; serde 뒤·자르기 전에 적용, CEL 필터도 마스킹된 값을 본다; 헤더 제외)
- [x] 발행 (`POST .../messages`, 쓰기 가능한 serde: string·base64·hex·정수·uuid, 헤더, tombstone; 우측 드로어)
- [x] CSV 내보내기 (`GET .../messages/export`, 조회와 같은 조건, 자르지 않음, 최대 100만 행)

## 4. 스키마
- [x] Schema Registry CRUD, 호환성 (`ottla-integr`, `schema_registry = { url }`; Redpanda SR에서 확인; 버전 diff)
- [x] SR serde: Avro, Protobuf, JSON Schema, 참조 해석 (`schema-registry` serde; Avro·Protobuf·JSON Schema와 참조를 실제 SR로 확인)
- [x] SR serde로 발행: `<topic>-key|value` 최신 스키마로 JSON 인코딩 (Avro·JSON·Protobuf 첫 메시지; Redpanda에서 Avro 확인)
- [x] WASM serde 플러그인: `[[clusters.wasm]]` topics/file, `wasm` serde(읽기 전용). `wasmi`로 실행 — import 없음, 레코드마다 새 인스턴스, 연료·메모리 한도. ABI는 `memory`·`alloc`·`decode`; 예제 `examples/wasm-serde`(Rust). 4.4에서 확인

## 5. 관리
- [x] 토픽 생성·삭제·설정 변경, 파티션 증가, 레코드 삭제(퍼지) (`Admin` trait, `crates/kafka/src/admin.rs`; 로컬 4.1에서 확인)
- [x] 브로커 설정, 로그 디렉터리
- [x] ACL, SCRAM(SASLprep 없음, Kafka와 같음)
- [x] 쿼터
- [x] 파티션 재할당(목록·시작·취소, 선호 리더 선출 API; 브로커 3대에서 실제 이동 확인)
- [x] 오프셋 리셋(earliest·latest·offset·timestamp·shift), 그룹 삭제
- [x] 토픽 분석: 최신 N건 표본의 크기·null·고유 키·파티션별·시간대별 통계

## 6. 연동
- [x] Kafka Connect: 커넥터 목록·상세·생성·설정·일시정지/재개/정지/재시작·태스크 재시작·삭제, 플러그인, 비밀 값 마스킹 (cp-kafka-connect 7.9에서 확인)
  - [x] Debezium: `ottla-connect`에 PostgreSQL 커넥터 2.7.4 설치, `ottla-pg`(Postgres 15, `wal_level=logical`, `ottla-redpanda`의 네트워크)의 `orders` 테이블을 `pg-orders` 커넥터로 수집. ottla로 생성 → 상태·태스크·Topics 탭(`dbz.public.orders`)·`database.password` 마스킹, 변경 이벤트(r·u·d·tombstone) 조회와 CEL 필터(`value.op == "u"`) 확인
- [x] ksqlDB: 문장 실행, 쿼리(1,000행·10초 제한, 응답 형식 2종) (cp-ksqldb-server 7.9에서 확인)
- [x] 메트릭: 추론 메트릭 노출 (`GET /metrics`, Prometheus 형식, 인증·RBAC 적용)
- [x] 메트릭: 브로커 Prometheus 엔드포인트 스크래핑(`[clusters.metrics]`; `/metrics` 재노출, Brokers·Metrics 화면의 바이트 처리율). 모의 exporter로 확인. 실제 JMX exporter(jmx_prometheus_javaagent 1.0.1, Kafka 4.2.0, 규칙 `.*`)에서도 확인: 시리즈 1만여 개 재노출, 바이트 처리율이 exporter의 OneMinuteRate와 일치
- [x] Metrics 화면: 클러스터 지표 추이 6종
- [x] 그래프: Overview의 초당 유입 메시지·전체 consumer lag, 토픽 상세의 초당 유입 메시지·그룹 상세의 lag (`.../topics/{name}/history`, `.../groups/{id}/history`). 토픽·그룹별 시리즈는 값이 그대로인 구간의 양 끝만 저장. 로컬 4.1에서 확인 (그룹 lag은 권한 밖 토픽 몫도 합산)
- [x] 통합 검색: 상단 검색창, 토픽·그룹·스키마·커넥터 이름 (여러 단어 AND, 정확·접두·단어 시작·포함 순). `[message_index]`가 있으면 메시지 본문도

## 7. 부가
- [x] LDAP/AD: `[auth.ldap]` (서비스 계정으로 검색 → 사용자 DN으로 bind, 그룹 → `group:<name>`; `active_directory = true`면 sAMAccountName·중첩 그룹 기본 필터). OpenLDAP 컨테이너(`ottla-ldap`)로 로그인·그룹 역할 확인, 실제 AD는 미검증
- [x] OAuth2/OIDC: 인가 코드 + PKCE (`[auth.oidc]`), Dex로 로그인·그룹 역할 확인
- [x] 역할 추출기: 일반 OIDC 그룹 클레임 → `group:<name>` 주체
- [x] 역할 추출기: `[auth.oidc] provider` = cognito(`cognito:groups`)·google(`hd` 도메인)·github(조직·`조직/팀`, OAuth + API), LDAP·AD는 `[auth.ldap]`. GitHub는 모의 API 테스트, 세 공급자 모두 실제 서비스로는 미검증
- [x] Settings 화면: 유효 설정 읽기 전용 표시 (비밀 제외, `GET /api/settings`)
- [x] 동적 설정 편집, 설정 마법사: `dynamic_config = true`일 때 Settings 화면에서 설정 파일 편집 → 검사(파싱 + 클러스터 연결 시도) → 저장·즉시 적용(상태 통째 교체, 세션·이력 유지, 이전 파일은 `.bak`). 클러스터 추가 마법사는 `[[clusters]]` 블록을 만들어 붙인다. listen 변경만 재시작 필요. API와 브라우저 테스트(`web/e2e/settings.spec.ts`)로 확인. 인증(`[auth]`)이 꺼져 있으면 편집 거부
- [x] remote MCP: `POST /mcp` Streamable HTTP(JSON 응답), 토큰·세션 인증 + RBAC + 감사, 읽기 도구 10종. 쓰기 도구 4종(`create_topic`·`produce_message`·`alter_topic_config`·`reset_consumer_group_offsets`, 삭제류 없음)은 `[mcp] write = true`일 때만; 로컬 4.1에서 호출·권한 거부·끄기 확인
- [x] MCP OAuth: 리소스 서버 방식(`[mcp.oauth] resource`·`audiences`). `/mcp`에서 `[auth.oidc]` 발급자의 JWT 액세스 토큰을 JWKS 서명·iss·aud·exp로 검증(비대칭 알고리즘만, 키 회전 시 재조회), 401에 `WWW-Authenticate: Bearer resource_metadata=…`, `/.well-known/oauth-protected-resource[/mcp]`. 토큰은 `/mcp`에서만 통하고 `/api`에는 안 통한다. Dex 2.41(RS256, password grant)로 확인: 수락·위조 거부·aud 불일치 거부. 불투명 토큰·GitHub는 아래 "알려진 공백"에서 추가, 실제 MCP 클라이언트의 전체 흐름은 위 "로컬에서 가능한 검증"에서 확인
- [x] ODD: `[odd]` url/token/topics/interval_secs. 토픽 → KAFKA_TOPIC 데이터셋(레지스트리의 key/value 스키마 필드, Avro·JSON Schema·Protobuf 모두 중첩까지), 커넥터 → JOB(입출력 토픽 계보). 로컬 ODD Platform으로 확인
- [x] Docker 이미지 (distroless, 54 MB, 로컬 빌드·실행 확인), Helm 차트 (`deploy/helm/ottla`, lint·template, kind 설치 확인)

## 후순위
- [x] `ottla` CLI: `login`·`context`(토큰은 0600 파일), `clusters`·`topics`·`topic`·`groups`·`group`·`consume`(`--follow`, `--filter`)·`produce`·`api`(임의 경로). 서버와 같은 바이너리, 인자 없으면 서버 실행
- [x] 시간대 전환(UTC·현지): 상단 바 버튼(`UTC`·`+09:00`, 이 브라우저에 저장, 기본 UTC). 표시와 시간 입력(메시지 seek·Until, 복사, 오프셋 리셋)이 같은 시간대를 따르고, 입력은 절대 시각으로 들고 있어 전환해도 의미가 바뀌지 않음. URL의 `ts`·`toTs`는 `…Z` 절대 시각(시간대 없는 옛 링크는 UTC). 세 브라우저 e2e(Asia/Seoul)로 확인

## 결정
- 구버전 Kafka(3.9 미만) 미지원
- 시각은 UTC로 통일 (2026-12-04): 표시는 ISO 8601 `…Z`, 시간 입력(메시지 seek·Until, 오프셋 리셋)도 UTC로 해석하고 옆에 `UTC` 표기(상단 바에서 브라우저 시간대로 전환 가능). 메시지 seek는 화면에서 확인, 오프셋 리셋도 브라우저 시간대를 Asia/Seoul로 두고 미리 보기로 확인
- UI 문구 영어, 라이트·다크 테마 (`DESIGN.md`, 시스템 설정 + 상단 바 전환)
- 제거 (2026-12-11, 과한 기능 정리):
  - 서버 자체 HTTPS(`[tls]`): TLS는 Ingress·프록시가 맡음. 인증서 갱신에 재시작이 필요했음
  - TUI(`ottla tui`): 웹 UI·CLI와 겹침
  - PushGateway·remote write(`[metrics]`): Prometheus가 `/metrics`를 수집하면 됨
  - UI 안의 AI 도우미(`[assistant]`): MCP 서버에 사용자의 Claude를 붙이면 같은 일. 실제 API로는 미확인이었음
  - 변경 승인 흐름(Change requests): 메모리에만 보관·알림 없음, 승인자 권한으로 API를 재실행하는 구조가 민감
  - SAML(`[auth.saml]`): XML 서명 검증을 직접 구현해 위험이 큼. Rust 라이브러리(samael)는 xmlsec1·libxml2 C 의존이라 정적·distroless 빌드와 안 맞음. OIDC나 프록시 헤더 인증으로 대신
