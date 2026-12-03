# 화면 기획

와이어프레임: `wireframe/index.html` (브라우저로 열기, 빌드 불필요, 목 데이터).

## 전체 구조

- 상단 바: 로고, 클러스터 전환, 전역 검색(⌘K: 토픽·그룹·스키마·커넥터), 테마 전환, 사용자 메뉴
- 사이드바: 선택한 클러스터의 메뉴. 클러스터에 설정되지 않은 연동(SR, Connect, ksqlDB)과 권한 없는 메뉴는 숨김
- URL이 상태를 가진다: 탭, 검색어, 페이지, 메시지 조회 조건까지 쿼리스트링에 반영해 링크 공유 가능

## 공통 패턴

| 패턴 | 구성 | 쓰는 곳 |
|---|---|---|
| 목록 | 검색·필터 바, 표(서버 정렬·페이징, 가상 스크롤), 일괄 작업 | 토픽, 그룹, 스키마, 커넥터, ACL, 쿼터, 브로커 |
| 상세 | 제목 + 작업 버튼, 탭, 요약 수치 + 표 | 토픽, 브로커, 그룹, 스키마, 커넥터 |
| 폼 | 필드 + 인라인 검증, 생성·수정·복제 공용 | 토픽 생성, 커넥터, ACL, 쿼터, 클러스터 마법사 |
| 드로어 | 목록을 떠나지 않는 짧은 작업 | 메시지 발행, ACL 생성, 설정 값 수정 |
| 확인 | 파괴적 작업은 대상 이름 입력 확인 | 토픽 삭제, 퍼지, 오프셋 리셋, 그룹 삭제 |

## 라우트

| 경로 | 화면 | 탭 | 단계 |
|---|---|---|---|
| `/login` | 로그인 | | 1 |
| `/` | 클러스터 목록 | | 1 |
| `/c/:c` | 클러스터 개요 | | 2 |
| `/c/:c/brokers` | 브로커 목록 | Brokers, Reassignments | 2, 5 |
| `/c/:c/brokers/:id` | 브로커 상세 | Overview, Config, Log dirs, Metrics | 2, 5, 6 |
| `/c/:c/topics` | 토픽 목록 | | 2 |
| `/c/:c/topics/~new` | 토픽 생성 | | 5 |
| `/c/:c/topics/:name` | 토픽 상세 | Overview, Messages, Consumers, Config, Statistics | 2, 3, 5 |
| `/c/:c/groups` | 컨슈머 그룹 목록 | | 2 |
| `/c/:c/groups/:id` | 그룹 상세 | Offsets & lag, Members, Reset offsets (+ streams: Topology) | 2, 5 |
| `/c/:c/schemas` | 스키마 목록 | | 4 |
| `/c/:c/schemas/:subject` | 스키마 상세 (버전, diff, 참조) | | 4 |
| `/c/:c/connect` | 커넥터 목록 | Connectors, Connect clusters, Plugins | 6 |
| `/c/:c/connect/:name` | 커넥터 상세 | Tasks, Config, Topics | 6 |
| `/c/:c/ksql` | ksqlDB 쿼리 | | 6 |
| `/c/:c/acls` | ACL | ACLs, SCRAM users | 5 |
| `/c/:c/quotas` | 쿼터 | | 5 |
| `/c/:c/transactions` | 트랜잭션 목록 (id 검색, Open only) | | 5 |
| `/c/:c/transactions/:id` | 트랜잭션 상세 (상태, 프로듀서, 타임아웃, 파티션) | | 5 |
| `/c/:c/metrics` | 그래프 | | 6 |
| `/settings` | 설정 | Clusters(마법사), Authentication, Roles, Audit log, Serde plugins | 1, 7 |

## 메시지 뷰어 (토픽 상세 > Messages)

공통 패턴에 안 맞는 유일한 화면.

- 조회 조건: Mode(Newest first / Oldest first / Live tail), 파티션, seek(offset·timestamp), 끝 경계(offset·timestamp), key·value serde, CEL 필터, 텍스트 포함
- 상태 줄: 스트리밍 여부, 스캔 수, 매치 수, 경과 시간, 바이트. Stop으로 즉시 중단
- 표: partition, offset, timestamp, key, value 앞부분. 가상 스크롤, 컬럼 선택
- 행 펼침: Value / Key / Headers / Metadata 탭. 이때 전체 페이로드 요청. 복사, 다운로드, 재발행
- 발행: 우측 드로어
- 저장된 필터, CSV 내보내기

## 확정 (2026-12-04)

1. UI 문구 언어: 영어
2. 내비게이션: 클러스터 하나를 고르고 그 안에서 이동하는 구조(사이드바에 클러스터 트리 없음)
3. 다크 모드: 시스템 설정을 따르고, 상단 바의 Theme 버튼으로 auto → light → dark 전환(브라우저에 저장)
4. 트랜잭션: 목록·상세 화면을 둔다(읽기 전용, `cluster_config` view 권한)
