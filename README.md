# Docker Apache Kafka Cluster (KRaft — Tách riêng Controller & Broker)

Bộ cấu hình Docker Compose triển khai cụm **Apache Kafka 4.4.0** (**KRaft mode — không ZooKeeper**) theo chuẩn production trên **nhiều máy trong mạng LAN**: tách riêng hoàn toàn vai trò **Controller (quorum)**, **Broker (dữ liệu)** và **Kafbat Kafka UI `v1.5.1`**.

Mỗi thư mục (`controller/`, `broker/`, `ui/`) đều **tự chứa (self-contained)**: trên máy nào chỉ cần copy đúng thư mục vai trò đó, cấu hình `.env` rồi chạy `docker compose up -d`.

---

## 1. Kiến trúc & Quy ước Node ID

```mermaid
%%{init: {'flowchart': {'curve': 'basis', 'nodeSpacing': 40, 'rankSpacing': 55}}}%%
flowchart TB
  subgraph CLIENTS["TẦNG ỨNG DỤNG & QUẢN TRỊ  •  Clients & Operations"]
    direction LR
    PROD["Producer Apps\nacks=all • idempotent"]
    CONS["Consumer Groups\nmanual commit"]
    UI["Kafbat Kafka UI v1.5.1\n192.168.1.30:8082"]
  end

  subgraph DATA["TẦNG DỮ LIỆU  •  Dedicated Brokers (TCP :9092 • RF=3, min.ISR=2)"]
    direction LR
    B1["Broker 101\nID: 101 • 192.168.1.21:9092"]
    B2["Broker 102\nID: 102 • 192.168.1.22:9092"]
    B3["Broker 103\nID: 103 • 192.168.1.23:9092"]
    B4["Broker 104+ (Scale Out)\nID: 104+ • 192.168.1.24:9092"]
    B1 <-->|"Replication"| B2
    B2 <-->|"Replication"| B3
    B3 -.->|"Rebalance"| B4
  end

  subgraph CTRL["TẦNG ĐIỀU PHỐI  •  Dedicated KRaft Controllers (TCP :9093 • Quorum 3 Node)"]
    direction LR
    C1["Controller 1 (Voter)\nID: 1 • 192.168.1.11:9093"]
    C2["Controller 2 (Voter)\nID: 2 • 192.168.1.12:9093"]
    C3["Controller 3 (Voter)\nID: 3 • 192.168.1.13:9093"]
    C1 <-->|"Raft Quorum"| C2
    C2 <-->|"Raft Quorum"| C3
    C1 <-->|"Raft Quorum"| C3
  end

  PROD ==>|"Produce :9092"| DATA
  CONS ==>|"Consume :9092"| DATA
  UI -->|"Bootstrap :9092"| DATA
  DATA -->|"Metadata & Heartbeat :9093"| CTRL

  classDef clientNode fill:#1e293b,stroke:#64748b,stroke-width:1.5px,color:#f8fafc
  classDef uiNode fill:#3b0764,stroke:#a855f7,stroke-width:1.5px,color:#faf5ff
  classDef brokerNode fill:#0f2942,stroke:#38bdf8,stroke-width:1.8px,color:#f0f9ff
  classDef scaleNode fill:#0f2942,stroke:#38bdf8,stroke-width:1.5px,stroke-dasharray: 5 4,color:#bae6fd
  classDef ctrlNode fill:#052e16,stroke:#22c55e,stroke-width:1.8px,color:#f0fdf4

  class PROD,CONS clientNode
  class UI uiNode
  class B1,B2,B3 brokerNode
  class B4 scaleNode
  class C1,C2,C3 ctrlNode

  style CLIENTS fill:transparent,stroke:#64748b,stroke-width:1.5px,stroke-dasharray: 4 3,color:#94a3b8
  style DATA fill:transparent,stroke:#0284c7,stroke-width:1.8px,color:#38bdf8
  style CTRL fill:transparent,stroke:#16a34a,stroke-width:1.8px,color:#4ade80
```

> **Luồng kết nối chuẩn:** Ứng dụng & Kafka UI **chỉ kết nối Broker (`:9092`)** — không kết nối trực tiếp tới Controller (`:9093`). Cổng `:9093` chỉ mở nội bộ giữa các máy Controller và Broker để đồng bộ KRaft metadata.

### Quy ước IP mẫu & Node ID (tránh trùng khi mở rộng)

| Máy | Thư mục copy | `KAFKA_NODE_ID` | IP LAN tĩnh mẫu | Cổng mở Firewall | Vai trò |
| :--- | :--- | :---: | :--- | :---: | :--- |
| Máy 1 | `controller/` | `1` | `192.168.1.11` | TCP `9093` | Controller (`quorum voter`) |
| Máy 2 | `controller/` | `2` | `192.168.1.12` | TCP `9093` | Controller (`quorum voter`) |
| Máy 3 | `controller/` | `3` | `192.168.1.13` | TCP `9093` | Controller (`quorum voter`) |
| Máy 4 | `broker/` | `101` | `192.168.1.21` | TCP `9092` | Broker (`data + client`) |
| Máy 5 | `broker/` | `102` | `192.168.1.22` | TCP `9092` | Broker (`data + client`) |
| Máy 6 | `broker/` | `103` | `192.168.1.23` | TCP `9092` | Broker (`data + client`) |
| Máy 7 *(tùy chọn)* | `ui/` | — | `192.168.1.30` | TCP `8082` *(nếu mở LAN)* | Kafbat Kafka UI |
| Máy 8+ *(mở rộng)* | `broker/` | `104`, `105`, ... | `192.168.1.24`, ... | TCP `9092` | Broker mở rộng nóng |

> - **3 Controller** chịu lỗi mất 1 controller và đủ cho cụm rất lớn. Khi cần tăng tải/dung lượng, **chỉ thêm máy Broker (`104`, `105`, ...)**.
> - **Controller**: cần I/O ổn định, RAM/disk nhỏ hơn Broker.
> - **Broker**: ưu tiên RAM lớn (OS page cache), ổ SSD/NVMe nhanh và mạng LAN tốc độ cao.

---

## 2. Cấu trúc thư mục

```text
docker-kafka/
├── controller/
│   ├── docker-compose.yml   # Dedicated KRaft Controller (process.roles=controller)
│   ├── .env.example         # Mẫu biến môi trường (commit lên Git)
│   └── .env                 # Biến môi trường thực tế (ignored)
├── broker/
│   ├── docker-compose.yml   # Dedicated Kafka Broker (process.roles=broker)
│   ├── .env.example         # Mẫu biến môi trường (commit lên Git)
│   └── .env                 # Biến môi trường thực tế (ignored)
├── ui/
│   ├── docker-compose.yml   # Kafbat Kafka UI v1.5.1 (chạy trên 1 máy quản trị)
│   ├── .env.example         # Mẫu biến môi trường (commit lên Git)
│   └── .env                 # Biến môi trường thực tế (ignored)
├── .gitignore               # Loại trừ .env, .env.*, data/, *.log, __pycache__/, producer.py, consumer.py
├── producer.py              # Script test gửi message (local, ignored)
├── consumer.py              # Script test nhận message (local, ignored)
└── README.md                # Tài liệu hướng dẫn triển khai và vận hành
```

---

## 3. Chuẩn bị trước khi triển khai (bắt buộc)

1. **Docker & Docker Compose v2** đã cài sẵn trên mọi máy.
2. **Đặt IP LAN tĩnh (Static IP / DHCP Reservation)** trên router cho từng máy *(đổi IP sẽ làm gãy quorum hoặc client mất kết nối)*.
3. **Đồng bộ giờ hệ thống (NTP)** giữa tất cả các máy trong cụm.
4. **Dùng duy nhất 1 `KAFKA_CLUSTER_ID`** (22 ký tự URL-safe Base64) cho **toàn bộ** máy Controller và Broker. Có thể dùng giá trị đã tạo sẵn trong `controller/.env` / `broker/.env`, hoặc tạo mới:
   - **PowerShell:**
     ```powershell
     [Convert]::ToBase64String([Guid]::NewGuid().ToByteArray()).TrimEnd('=').Replace('+','-').Replace('/','_')
     ```
   - **Bash:**
     ```bash
     docker run --rm apache/kafka:4.4.0 /opt/kafka/bin/kafka-storage.sh random-uuid
     ```
5. **Mở Firewall đúng theo vai trò** trên từng máy:
   - **Windows (PowerShell quyền Administrator):**
     ```powershell
     # Trên mỗi máy Controller (chỉ mở 9093)
     New-NetFirewallRule -DisplayName "Kafka Controller (LAN)" -Direction Inbound -Protocol TCP -LocalPort 9093 -Action Allow

     # Trên mỗi máy Broker (chỉ mở 9092)
     New-NetFirewallRule -DisplayName "Kafka Broker (LAN)" -Direction Inbound -Protocol TCP -LocalPort 9092 -Action Allow
     ```
   - **Linux (UFW):**
     ```bash
     sudo ufw allow 9093/tcp   # Trên máy Controller
     sudo ufw allow 9092/tcp   # Trên máy Broker
     ```
6. **Kiểm tra thông cổng giữa các máy** trước khi khởi chạy:
   - **PowerShell:** `Test-NetConnection 192.168.1.11 -Port 9093`
   - **Linux/macOS:** `nc -zv 192.168.1.11 9093`

---

## 4. Triển khai từng bước

### Bước 1: Triển khai 3 máy Controller

Copy thư mục `controller/` lên cả 3 máy Controller. Trên từng máy, đảm bảo có file `.env` (copy từ `.env.example` nếu chưa có):

```bash
cd controller
cp .env.example .env      # PowerShell: Copy-Item .env.example .env
```

Chỉnh `.env` trên từng máy:

| Biến | Giá trị | Ghi chú |
| :--- | :--- | :--- |
| `KAFKA_VERSION` | `4.4.0` | **Giống nhau** trên toàn cụm |
| `KAFKA_CLUSTER_ID` | `<22_KY_TU>` | **Giống nhau** trên toàn cụm (Controller & Broker) |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@192.168.1.11:9093,2@192.168.1.12:9093,3@192.168.1.13:9093` | **Giống nhau** trên toàn cụm, thay bằng IP LAN thật |
| `KAFKA_NODE_ID` | `1` / `2` / `3` | **Khác nhau** trên từng máy Controller |
| `CONTROLLER_PORT` | `9093` | Phải khớp với cổng trong `KAFKA_CONTROLLER_QUORUM_VOTERS` |
| `KAFKA_DATA_VOLUME` | `kafka_controller_data` | Có thể đổi sang đường dẫn SSD thực tế (ví dụ `/mnt/ssd/kafka-controller`) |
| `KAFKA_HEAP_OPTS` | `-Xms512m -Xmx1g` | Chỉnh theo RAM máy |
| `TZ` | `Asia/Ho_Chi_Minh` | Múi giờ container |

Kiểm tra cú pháp và khởi chạy trên **cả 3 máy Controller**:
```bash
docker compose config --quiet
docker compose up -d
```

*(Máy lên trước sẽ tự chờ đủ 2/3 controller rồi bầu Leader KRaft và chuyển sang trạng thái `healthy`.)*

---

### Bước 2: Triển khai 3+ máy Broker

Copy thư mục `broker/` lên từng máy Broker. Trên từng máy, tạo `.env` từ `.env.example` (nếu chưa có):

```bash
cd broker
cp .env.example .env      # PowerShell: Copy-Item .env.example .env
```

Chỉnh `.env` trên từng máy:

| Biến | Giá trị mẫu | Ghi chú |
| :--- | :--- | :--- |
| `KAFKA_VERSION` | `4.4.0` | **Giống nhau** trên toàn cụm |
| `KAFKA_CLUSTER_ID` | `<22_KY_TU>` | **Copy giống hệt** từ Controller |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | `1@192.168.1.11:9093,2@192.168.1.12:9093,3@192.168.1.13:9093` | **Copy giống hệt** từ Controller |
| `KAFKA_NODE_ID` | `101` / `102` / `103` | **Khác nhau** trên từng máy Broker |
| `BROKER_HOST_IP` | `192.168.1.21` / `.22` / `.23` | **IP LAN tĩnh thật của chính máy Broker đó** *(bắt buộc cho `PLAINTEXT` advertised listener)* |
| `BROKER_PORT` | `9092` | Cổng client & giao tiếp giữa các broker |
| `KAFKA_DEFAULT_REPLICATION_FACTOR` | `3` | Giữ `3` khi có >= 3 broker |
| `KAFKA_MIN_INSYNC_REPLICAS` | `2` | Chịu lỗi mất 1 broker không mất dữ liệu khi `acks=all` |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | `3` | Replication cho `__consumer_offsets` |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | `3` | Replication cho `__transaction_state` |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` | `2` | ISR tối thiểu cho transaction log |
| `KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR` | `3` | Replication cho `__share_coordinator_state` |
| `KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR` | `2` | ISR tối thiểu cho share coordinator |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | `false` | Tắt tự tạo topic theo chuẩn production |
| `KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS` | `3000` | Chờ consumer group ổn định khi rebalance lần đầu |
| `KAFKA_DATA_VOLUME` | `kafka_broker_data` | Có thể đổi sang đường dẫn SSD thực tế (ví dụ `/mnt/ssd/kafka-broker`) |
| `KAFKA_LOG_RETENTION_HOURS` | `168` | Thời gian lưu log mặc định (7 ngày) |
| `KAFKA_COMPRESSION_TYPE` | `producer` | Giữ nguyên chuẩn nén từ producer |
| `KAFKA_NUM_NETWORK_THREADS` / `KAFKA_NUM_IO_THREADS` | `3` / `8` | Chỉnh theo CPU & ổ đĩa |
| `KAFKA_HEAP_OPTS` | `-Xms1g -Xmx2g` | Thường đặt 25–40% RAM máy, phần còn lại cho OS page cache |
| `TZ` | `Asia/Ho_Chi_Minh` | Múi giờ container |

> **Rack Awareness (tùy chọn):** Khi các broker nằm ở nhiều switch/tủ rack/phòng máy khác nhau, bỏ comment `# KAFKA_BROKER_RACK: rack-a` trong `broker/docker-compose.yml` và đặt tên rack riêng cho từng máy.

Kiểm tra cú pháp và khởi chạy trên **từng máy Broker**:
```bash
docker compose config --quiet
docker compose up -d
```

---

### Bước 3: Triển khai Kafka UI trên 1 máy quản trị

Copy thư mục `ui/` lên máy quản trị:

```bash
cd ui
cp .env.example .env      # PowerShell: Copy-Item .env.example .env
```

| Biến | Giá trị mẫu | Ghi chú |
| :--- | :--- | :--- |
| `KAFKA_UI_VERSION` | `v1.5.1` | Tag cố định của `kafbat/kafka-ui` |
| `KAFKA_CLUSTER_NAME` | `lan-prod` | Tên cụm hiển thị trên UI |
| `KAFKA_BOOTSTRAP_SERVERS` | `192.168.1.21:9092,192.168.1.22:9092,192.168.1.23:9092` | Danh sách IP:PORT của các máy Broker |
| `KAFKA_UI_BIND_HOST` | `127.0.0.1` | Đổi thành `0.0.0.0` nếu muốn mở Web UI ra LAN |
| `KAFKA_UI_PORT` | `8082` | Cổng truy cập trên host (`8082->8080`) |
| `DYNAMIC_CONFIG_ENABLED` | `false` | Khuyến nghị `false` ở production |

Khởi chạy:
```bash
docker compose config --quiet
docker compose up -d
```

Truy cập `http://127.0.0.1:8082` *(nếu đặt `KAFKA_UI_BIND_HOST=0.0.0.0` để mở cho LAN, hãy mở TCP `8082` trên Firewall và bỏ comment `AUTH_TYPE: LOGIN_FORM` + `SPRING_SECURITY_*` trong `ui/docker-compose.yml` để bật đăng nhập)*.

---

## 5. Kiểm tra cụm & kết nối ứng dụng

### Kiểm tra trạng thái container trên từng máy

```bash
docker compose ps
```
Container phải ở trạng thái `Up ... (healthy)`.

### Kiểm tra KRaft Quorum (`CurrentVoters` & `CurrentObservers`)

Chạy trên bất kỳ máy Controller nào (ví dụ Controller 1):
```bash
docker exec kafka-controller-1 /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-controller 127.0.0.1:9093 describe --status
```

Đạt chuẩn khi thấy:
- `CurrentVoters`: đủ **3 Controller** (`id: 1, 2, 3`).
- `CurrentObservers`: đủ **3 Broker** (`id: 101, 102, 103`).

### Tạo topic chuẩn HA (`RF=3`, `min.insync.replicas=2`)

Chạy trên 1 máy Broker (do `KAFKA_AUTO_CREATE_TOPICS_ENABLE=false`):
```bash
docker exec kafka-broker-101 /opt/kafka/bin/kafka-topics.sh --create \
  --topic employee-events \
  --partitions 6 \
  --replication-factor 3 \
  --config min.insync.replicas=2 \
  --bootstrap-server 192.168.1.21:9092,192.168.1.22:9092,192.168.1.23:9092
```

Kiểm tra phân bổ leader & replica (ISR):
```bash
docker exec kafka-broker-101 /opt/kafka/bin/kafka-topics.sh --describe \
  --topic employee-events \
  --bootstrap-server 192.168.1.21:9092,192.168.1.22:9092,192.168.1.23:9092
```

### Kết nối từ ứng dụng (Producer / Consumer)

```python
bootstrap_servers = [
    "192.168.1.21:9092",
    "192.168.1.22:9092",
    "192.168.1.23:9092",
]
```

Khuyến nghị cấu hình Producer an toàn dữ liệu: `acks="all"` và `enable.idempotence=True`.

### Test chịu lỗi (High Availability)

- **Dừng thử 1 máy Broker** (ví dụ máy `102`): `docker compose stop` → các topic `RF=3, min.insync.replicas=2` vẫn ghi/đọc bình thường trên `101` & `103`. Bật lại: `docker compose start`.
- **Dừng thử 1 máy Controller** (ví dụ máy `2`): quorum vẫn còn `2/3` node hoạt động và bầu leader mới nếu cần.

---

## 6. Mở rộng cụm (Horizontal Scaling)

### Thêm máy Broker mới (`104`, `105`, ...) — Zero Downtime

Không cần dừng cụm cũ và **không cần sửa file cấu hình trên các máy Controller hay Broker cũ**:

1. Chuẩn bị máy mới có IP LAN tĩnh (ví dụ `192.168.1.24`), mở cổng TCP `9092`.
2. Copy thư mục `broker/` lên máy mới, copy `.env` từ một máy Broker đang chạy và chỉ đổi **2 dòng**:
   ```env
   KAFKA_NODE_ID=104
   BROKER_HOST_IP=192.168.1.24
   ```
3. Chạy `docker compose up -d` — broker `104` tự gia nhập cụm và xuất hiện trong `CurrentObservers` & Kafka UI.
4. *(Tùy chọn)* **Cân bằng lại partition của topic cũ** (topic mới tạo sẽ tự phân bổ sang `104`; topic cũ không tự di chuyển):

   Tạo `/tmp/topics.json` trong container `kafka-broker-101`:
   ```bash
   docker exec kafka-broker-101 sh -c 'cat > /tmp/topics.json <<EOF
   {"topics": [{"topic": "employee-events"}], "version": 1}
   EOF'
   ```

   Sinh kế hoạch phân bổ:
   ```bash
   docker exec kafka-broker-101 /opt/kafka/bin/kafka-reassign-partitions.sh \
     --bootstrap-server 192.168.1.21:9092 \
     --topics-to-move-json-file /tmp/topics.json \
     --broker-list "101,102,103,104" \
     --generate
   ```

   Copy phần JSON sau dòng `Proposed partition reassignment configuration` lưu vào `/tmp/plan.json`, sau đó thực thi và xác nhận hoàn tất:
   ```bash
   docker exec kafka-broker-101 /opt/kafka/bin/kafka-reassign-partitions.sh \
     --bootstrap-server 192.168.1.21:9092 \
     --reassignment-json-file /tmp/plan.json \
     --execute

   docker exec kafka-broker-101 /opt/kafka/bin/kafka-reassign-partitions.sh \
     --bootstrap-server 192.168.1.21:9092 \
     --reassignment-json-file /tmp/plan.json \
     --verify
   ```

### Tăng Controller (3 → 5 máy)

Chỉ cần khi muốn chịu lỗi mất đồng thời **2 máy Controller**. Dùng `KAFKA_NODE_ID=4` và `5` cùng `KAFKA_CLUSTER_ID`, cập nhật `KAFKA_CONTROLLER_QUORUM_VOTERS` lần lượt (rolling restart) trên toàn cụm để tránh gián đoạn quorum.

---

## 7. Vận hành, Bảo mật & Xử lý sự cố

### Lệnh vận hành cơ bản (chạy bên trong `controller/`, `broker/` hoặc `ui/`)

```bash
docker compose ps        # Xem trạng thái & healthcheck
docker compose logs -f   # Xem log theo thời gian thực
docker compose stop      # Dừng node (giữ dữ liệu)
docker compose start     # Khởi động lại node
docker compose down      # Gỡ container (giữ volume dữ liệu)

# CẢNH BÁO: Xóa vĩnh viễn volume dữ liệu của node trên máy đó
docker compose down -v
```

### Checklist Production thực tế

1. **Mã hóa & Xác thực**: Cấu hình hiện dùng `PLAINTEXT` trong mạng LAN nội bộ tin cậy. Khi chạy dữ liệu nhạy cảm hoặc ngoài LAN, cần bật **TLS/SSL + SASL (`SCRAM-SHA-512` hoặc `mTLS`) + ACL**, và giới hạn Firewall theo đúng IP của cụm/ứng dụng.
2. **Độ bền dữ liệu (đã bật sẵn trên Broker)**: `RF=3`, `min.insync.replicas=2`, `unclean.leader.election.enable=false`, `auto.create.topics.enable=false`, `stop_grace_period: 2m`.
3. **Log rotation (đã bật sẵn)**: `controller/` & `broker/` dùng `json-file` (`max-size: 50m`, `max-file: 5`); `ui/` dùng `max-size: 20m`, `max-file: 3`.
4. **Giám sát**: Kết hợp JMX Exporter + **Prometheus + Grafana** theo dõi `UnderReplicatedPartitions`, `OfflinePartitionsCount`, consumer lag và I/O đĩa.

### Xử lý sự cố thường gặp

1. **`InconsistentClusterIdException`**: `KAFKA_CLUSTER_ID` không khớp với metadata đã ghi trong volume. Kiểm tra lại mọi máy dùng chung đúng 1 `CLUSTER_ID`; chỉ chạy `docker compose down -v` khi chấp nhận khởi tạo lại node trống.
2. **Broker không lên `healthy` hoặc không xuất hiện trong `CurrentObservers`**: Kiểm tra cổng TCP `9093` từ máy Broker tới cả 3 máy Controller và đối chiếu `KAFKA_CONTROLLER_QUORUM_VOTERS` khớp tuyệt đối từng ký tự.
3. **Producer/Consumer từ máy khác bị timeout**: Kiểm tra `BROKER_HOST_IP` trong `broker/.env` đã là IP LAN thật của máy Broker đó chưa, và Firewall đã mở TCP `9092` chưa.
4. **Trùng `KAFKA_NODE_ID`**: Mỗi node trong toàn cụm bắt buộc có ID duy nhất (Controller: `1–5`, Broker: `101+`).
5. **Thay đổi IP máy**: Nếu buộc phải đổi IP của Broker, cập nhật `BROKER_HOST_IP` rồi chạy `docker compose up -d` và cập nhật `bootstrap_servers` ở ứng dụng/UI. Nếu đổi IP của Controller, cần cập nhật `KAFKA_CONTROLLER_QUORUM_VOTERS` trên toàn cụm (rolling restart).
