# 서버랙 PC 온도 모니터링 시뮬레이터 (RocksDB + Docker)

서버 48대(랙 4개 × 12대)의 CPU/GPU/MEM 온도를 시뮬레이션하고, 과열 경고와 함께 RocksDB에 저장한다.

| 컨테이너 | 구현 | 역할 | 포트(VM 내부) |
|---|---|---|---|
| `rack-R01` ~ `rack-R04` | Python, FastAPI | 서버 12대의 태스크와 온도를 시뮬레이션하고 monitor로 전송 | 8081 ~ 8084 |
| `monitor` | Java, Spring Boot, rocksdbjni | 온도 수신, 경고 판정, RocksDB 저장, 조회 | 8080 |

## 1. 환경과 설치

Ubuntu 24.04 VM, Docker와 compose, Python 3. Java, Maven과 rack의 Python 패키지는 Docker 안에서 설치되므로 VM에 따로 설치하지 않아도 된다.

```bash
sudo apt update
sudo apt install -y docker.io docker-compose-v2 docker-buildx python3-matplotlib
sudo usermod -aG docker $USER    # 로그아웃 후 다시 로그인해야 적용된다
```

## 2. 빌드와 실행

아래 명령은 모두 `src/` 폴더에서 실행한다.

```bash
docker compose build
docker compose up -d --wait                     # memtable 1MB (기본값)
MEMTABLE_KB=256 docker compose up -d --wait     # memtable 256KB (재빌드 필요 없음)
docker compose ps
```

## 3. 태스크와 조회

```bash
python3 scripts/rackctl assign R01 PC03 2 60    # 태스크 2개를 60초 동안 실행
python3 scripts/rackctl assign R01 PC03 2       # 중지할 때까지 실행
python3 scripts/rackctl stop R01 PC03 1         # 1개 중지
python3 scripts/rackctl stop R01 PC03 all       # 전부 중지

python3 scripts/rackctl status R01              # 서버별 태스크 수와 온도, 전송 상태
python3 scripts/rackctl temp R01 PC03 GPU 10    # 최근 10초 온도 (RocksDB 범위 조회)
python3 scripts/rackctl alerts                  # 전체 경고 (alerts R01, alerts R01 PC03도 가능)
python3 scripts/rackctl stats                   # SST 파일 수, flush와 compaction 횟수
```

rack은 측정값을 버퍼에 넣고 순서대로 보낸다. monitor가 멈추면 버퍼에 쌓아 두었다가(최대 7,200건, 1초 주기로 10분 분량) 돌아오면 다시 보내고, 버퍼가 차면 가장 오래된 값부터 버린다. `status`의 `재전송`, `대기`, `버림`이 이 상태를 보여준다.

`rackctl`은 Ubuntu 기본 Python만 쓰므로 따로 설치할 것이 없다. 서버 1대의 태스크는 최대 10개이고, 넘는 요청은 전체가 거절된다. `rackctl`은 아래 REST API를 부른다.

| 대상 | 요청 |
|---|---|
| rack | `POST /tasks` `{"pc":"PC03","count":2,"durationSec":60}` |
| rack | `DELETE /tasks?pc=PC03&count=1` (count 생략 시 전부) |
| rack | `GET /status` |
| monitor | `GET /temps?rack=R01&pc=PC03&device=GPU&lastSec=10` (또는 `from`, `to` 밀리초) |
| monitor | `GET /alerts?rack=R01&pc=PC03` (rack, pc 생략 가능) |
| monitor | `GET /stats` |
| monitor | `POST /readings` (rack이 온도를 보낼 때 사용) |

## 4. RocksDB 키

| 종류 | 키 | 값 |
|---|---|---|
| 온도 | `R01_PC03_CPU_1734651234567` | `62.37` |
| 경고 | `ALERT_R01_PC03_GPU_1734651299000` | `{"type":"START","temp":76.82,"tasks":2}` |

## 5. 측정 실험

전송 주기는 1초(초당 144건)로 고정하고 RocksDB memtable 크기를 바꿔 비교한다. 조건마다 10분이 걸린다. **시작할 때 `data/`의 기존 데이터를 지운다.**

```bash
python3 scripts/run_experiment.py 1024    # 조건 A: memtable 1MB
python3 scripts/run_experiment.py 256     # 조건 B: memtable 256KB
python3 scripts/plot.py                   # 그래프와 요약표
```

컨테이너가 뜬 뒤 monitor가 응답하면 20초 안정화하고 측정을 시작한다. 측정 1분에 랙마다 PC01~PC03에 태스크 2개씩을 5분 동안 배정한다.
끝나면 초당 쓰기 건수(목표 144건), 재전송 횟수, 버린 측정값 수, 경고 건수(START 12건, END 12건)가 출력된다. 버린 측정값이 있거나 재전송이 많으면 VM이 바빴던 것이므로 다시 실행한다.

결과는 `results/`에 저장된다.

- `memtable_1024kb.csv`, `memtable_256kb.csv`: 10초마다 기록한 측정값
- `alerts_1024kb.csv`, `alerts_256kb.csv`: 경고 기록
- `comparison.png`: 두 조건을 겹쳐 그린 그래프 (SST 파일 수, L0 파일 수, 누적 compaction, L0·L1 크기, 누적 compaction 쓰기량)
- `summary.md`: 실험 종료 시점의 비교표 (flush·compaction 횟수, 레벨별 파일 수, 쓰기 증폭)

## 6. 종료와 정리

```bash
docker compose down              # 종료 (데이터는 data/에 남는다)
sudo rm -rf data                 # RocksDB 데이터 삭제
docker compose down --rmi all    # 이미지까지 삭제
```
