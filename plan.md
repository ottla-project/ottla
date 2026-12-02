# Rust Kafka UI 구현 플랜

Rust 기반의 새 Kafka UI를 만든다. 백엔드, 프론트, API 모두 신규 설계. kafbat/kafka-ui는 기능 범위 참고용이며 API·설정·플러그인 호환은 목표가 아니다.

진행 관리는 `todo.md`.

## 목표

- kafbat 수준의 전체 기능 + share group, KIP-848 상태, streams group
- 단일 바이너리, JVM 없음, 낮은 메모리
- 대규모 클러스터(토픽 수만 개)와 대량 메시지 조회에서 반응성 유지

## 범위 참고 (현재 kafbat)

- 백엔드 Java 약 3만 줄, 프론트 약 4.7만 줄
- REST 엔드포인트 97개, 15개 영역: 클러스터, 브로커, 토픽, 메시지, 컨슈머 그룹, 스키마, Kafka Connect, ksqlDB, ACL, 쿼터, 그래프, Prometheus 노출, 앱 설정, 인증, 인가

## 기술 스택

| 계층 | 선택 |
|---|---|
| Kafka 클라이언트 | `krafka` (순수 Rust, Tokio) |
| 서버 | `axum`, REST + SSE |
| 프론트 | SolidJS 2 + `@solidjs/router` 2, 가상 스크롤은 필요 시 TanStack Virtual |
| 디자인 | `DESIGN.md` (Console: 조밀, 평면, 직각, 회색조 + 단일 강조색) |
| API 계약 | OpenAPI 신규 설계, 프론트 타입 생성 |
| 배포 | 프론트를 내장한 단일 바이너리, Docker 이미지, Helm 차트 |

## 구조

```
crates/
  kafka/     # KafkaBackend trait + krafka 구현 (패키지명은 `ottla-*`)
  serde/     # 내장 serde + WASM 플러그인 호스트
  auth/      # 인증, RBAC, 감사
  metrics/   # 스크래핑, 추론 메트릭, Prometheus 노출/푸시
  integr/    # Schema Registry, Connect, ksqlDB, ODD 클라이언트
  search/    # 전문 검색 인덱스
  server/    # axum, 설정, MCP, 프론트 내장
web/         # SolidJS
```

- krafka는 `KafkaBackend` trait 뒤에 둔다. 막히면 `kafka-protocol` 기반 구현으로 교체한다. 버전 고정.
- 클러스터당 `Kafka` 인스턴스 하나, admin·consumer·producer가 커넥션 풀을 공유한다.

## 성능 설계

| 지점 | 방식 |
|---|---|
| 메시지 스트리밍 | SSE, 서버에서 필터·디코딩 후 배치 전송, 클라이언트가 끊기면 컨슈머 즉시 종료 |
| 서버 메모리 | 사용자별 버퍼 없음, 상한 있는 채널과 역압으로 fetch 조절 |
| 큰 페이로드 | 목록에는 앞부분만, 행을 펼칠 때 전체 요청 |
| 디코딩 | 원본 `Bytes` 유지, 전송 대상만 디코딩 |
| 목록 | 서버 페이징 + 검색, 프론트 가상 스크롤 |
| 메타데이터 | 클러스터 단위 TTL 캐시, 사용자 간 공유 |
| lag | 그룹 오프셋과 끝 오프셋을 브로커 단위로 묶어 병렬 조회 |
| 연결 | 클러스터 지연 연결, 유휴 커넥션 정리 |

## 기능별 구현

| 영역 | 구현 | 난이도 |
|---|---|---|
| Kafka admin | krafka admin: 토픽, 설정, ACL, 쿼터, 재할당, 로그 디렉터리, SCRAM, 트랜잭션, feature | 중 |
| 메시지 조회 | Forward / Backward / Tailing / Range emitter, 커서, 스로틀 | 상 |
| 메시지 필터 | CEL | 중 |
| 내장 serde | String, Base64, Hex, Int/UInt 32·64, UUID, Avro embedded, Protobuf file/raw, MessagePack, `__consumer_offsets`, MM2 3종, Struct | 중 |
| Schema Registry serde | Avro, Protobuf, JSON Schema, 참조 해석 (`apache-avro`, `prost-reflect`) | 상 |
| serde 플러그인 | WASM (`wasmtime`) | 중 |
| 데이터 마스킹 | Mask, Replace, Remove, 필드 선택 | 하 |
| 인증 | 비활성, 로그인 폼, LDAP/AD, OAuth2/OIDC | 상 |
| RBAC | 리소스 11종, 역할 추출기 6종 (Cognito, GitHub, Google, 일반 OAuth, LDAP, AD) | 상 |
| 감사 로그 | 토픽, 콘솔 | 하 |
| 메트릭 | Prometheus 스크래핑, 추론 메트릭, 노출, PushGateway, remote write | 상 |
| 그래프 | PromQL 템플릿, Prometheus 프록시 | 하 |
| 전문 검색 | `tantivy` 또는 자체 n-gram 인덱스 | 중 |
| Kafka Connect | REST 클라이언트, 커넥터 CRUD·태스크·플러그인 | 중 |
| ksqlDB | REST 클라이언트, 최소 파서 | 중 |
| 토픽 분석, CSV | 백그라운드 태스크 | 하 |
| 동적 설정 | 런타임 설정 수정과 재로드, 설정 마법사 | 중 |
| 클라우드 인증 | MSK IAM·OIDC는 krafka 내장, Azure/GCP는 OAUTHBEARER 토큰 제공자 | 중 |
| MCP | 서버 내장 remote MCP (Streamable HTTP, `/mcp`). REST와 같은 인증·RBAC·감사를 거친다 | 중 |
| ODD | 서버 내장 | 중 |
| CLI (후순위) | `argocd` CLI처럼 서버 API를 호출하는 `ottla` CLI. 로그인, 컨텍스트 전환, 리소스 조회·조작 | 중 |
| 신규 | share group, KIP-848 상태, streams group | 중 |

## Java와 다르게 가는 부분

1. **JMX 스크래핑**: JMX는 Java RMI라 Rust 클라이언트가 없다. 브로커의 Prometheus JMX exporter 또는 Jolokia를 HTTP로 읽는다.
2. **serde 플러그인**: Java jar 로딩 대신 WASM 플러그인.

## 구현 순서

생략 없음. 순서는 의존성 때문이다.

| 단계 | 내용 |
|---|---|
| 0. 검증 | krafka를 실제 클러스터 인증으로 연결(SASL, mTLS, MSK IAM, OAUTHBEARER 토큰 제공자), 그룹 없는 컨슈머로 역방향 조회, SSE 부하와 RSS 측정 |
| 1. 뼈대 | 설정 로더, 클러스터 팩토리, 인증(비활성, 로그인 폼), RBAC 골격(권한 모델, 미들웨어), 감사 |
| 2. 코어 조회 | 브로커, 토픽, 컨슈머 그룹(share/streams 포함), 통계 스케줄러와 캐시 |
| 3. 메시지 | emitter 4종, CEL 필터, 내장 serde, 마스킹, 발행, CSV |
| 4. 스키마 | Schema Registry CRUD·호환성, SR serde 3종, WASM 플러그인 |
| 5. 관리 | 토픽·설정 변경, ACL, 쿼터, 재할당, 오프셋 리셋, 토픽 분석 |
| 6. 연동 | Connect, ksqlDB, 메트릭, 그래프, 전문 검색 |
| 7. 부가 | LDAP/AD, OAuth2/OIDC, 역할 추출기 6종, 동적 설정 UI, MCP, ODD, Helm 차트 |

- RBAC 골격을 1단계에 두는 이유: 모든 엔드포인트가 권한 검사를 거치므로 나중에 넣으면 전부 다시 손봐야 한다. 인증 제공자와 역할 추출기는 그 뒤에 꽂기만 하면 되므로 7단계.
- 프론트는 각 단계와 병행한다.

## 테스트

- 단위: krafka 인프로세스 `FakeBroker`
- 통합: Kafka 3.9 ~ 4.x, Redpanda 컨테이너
- E2E: Playwright

## 리스크

| 리스크 | 대응 |
|---|---|
| krafka 성숙도 (2026-02 시작, 사실상 1인 유지, 0.x) | 0단계 검증, trait 격리, 버전 고정, `kafka-protocol` 대체 경로 |
| 역방향 조회나 특정 인증이 krafka에서 안 될 가능성 | 0단계에서 확인, 실패 시 해당 부분만 프로토콜 직접 구현 |
| Kafka 3.9 미만 브로커 미지원 (krafka 제약) | 확정: 지원하지 않는다 |
| Rust CEL, LDAP, OIDC, JSON Schema crate 성숙도 미확인 | 1단계, 3단계 착수 전 각각 검증 |
| 규모 (기존 합계 약 7.7만 줄 상당) | 가장 무거운 인증/RBAC, emitter, SR serde를 먼저 설계 |
