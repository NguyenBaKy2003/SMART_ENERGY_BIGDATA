# SMART ENERGY BIG DATA

**Hệ thống phân tích tiêu thụ điện thông minh sử dụng Apache Spark và Hadoop HDFS**

| Thông tin | Nội dung |
|---|---|
| Sinh viên | Nguyễn Bá Kỳ |
| Mã sinh viên | A44915 |
| Lớp | TI35CL02 |
| Trường | Đại học Thăng Long |
| Đề tài | 30 – Phân tích tiêu thụ điện thông minh |
| Phiên bản mục tiêu | V2.0.0 (HDFS-first) |

> Các kết quả thực nghiệm dưới đây thuộc bản đã nghiệm thu M15–M18 trước cleanup V2. Cần chạy kiểm thử hồi quy sau khi thay đổi source. Dữ liệu và biểu giá là mô phỏng, không dùng để lập hóa đơn thật.

## 1. Giới thiệu

Hệ thống sinh dữ liệu công tơ, lưu trữ trên Hadoop HDFS, xử lý bằng Spark theo các tầng Raw, Bronze, Silver, Gold, phân tích điện năng, công suất, chi phí và bất thường. Streamlit và DuckDB phục vụ dashboard; Structured Streaming hỗ trợ giám sát sự kiện và thực nghiệm throughput, latency, backlog, watermark và recovery.

## 2. Công nghệ và kiến trúc

| Thành phần | Công nghệ |
|---|---|
| Ngôn ngữ | Python 3.11.9 |
| JVM | Java 11 |
| Xử lý | PySpark 3.5.3, local[4] |
| Lưu trữ | Hadoop HDFS 3.3.4, Docker, replication 1 |
| Định dạng | Parquet, CSV, JSON Lines |
| Dashboard | Streamlit, DuckDB, Plotly |
| Tự động hóa | Windows PowerShell 5.1 |
| Quản lý mã nguồn | Git / GitHub |

```mermaid
flowchart TD
    A[Generator] --> B[HDFS Raw nghiệp vụ]
    A --> S[HDFS Benchmark S M L V2]
    B --> C[Bronze]
    C --> D[Silver Data Quality]
    D --> Q[Quarantine]
    D --> E[Consumption Engine]
    E --> F[Aggregation / Cost / Anomaly]
    F --> G[HDFS Gold]
    G --> H[Local Gold Snapshot]
    H --> I[DuckDB / Streamlit]
    S --> J[M17 Batch Benchmark]
    S --> K[M18 Event Replay]
    K --> L[Local JSON Inbox]
    L --> M[Structured Streaming]
    M <--> N[Checkpoint]
    M --> O[Benchmark Sink / Metrics]
    P[Realtime nghiệp vụ V1] --> I
```

Nhánh M18 độc lập với Realtime Dashboard. Bộ dữ liệu nghiệp vụ đã nghiệm thu là LARGE V1; các benchmark dùng Generator V2, không dùng chung manifest nghiệp vụ.

## 3. Cấu trúc dự án

```text
SMART_ENERGY_BIGDATA/
├── 01_docs/          # Báo cáo, kiến trúc, hướng dẫn
├── 02_config/        # Profiles, storage, benchmark, streaming
├── 03_src/
│   ├── analytics/
│   ├── batch/
│   ├── benchmark/
│   ├── common/
│   ├── generator/
│   ├── replay/
│   ├── storage/
│   └── streaming/
├── 04_data/          # Dữ liệu phát sinh, không commit
├── 05_dashboard/
├── 06_tests/         # Tests và evidence
├── 07_scripts/       # PowerShell automation
├── 08_logs/          # Không commit
├── 09_infrastructure/hdfs/
├── 10_release/       # Không commit
├── requirements.txt
└── README.md
```

## 4. Cài đặt môi trường (máy mới)

Yêu cầu: Windows, Python 3.11, Java 11, Docker Desktop chạy Linux containers, Git và Hadoop native binaries tương thích với Hadoop 3.3.4 (`winutils.exe`, `hadoop.dll`). Kiểm tra đường dẫn Java, Hadoop và Python trong `07_scripts/setup/Set-Environment.ps1`; không sao chép nguyên đường dẫn máy khác nếu không phù hợp.

```powershell
# Sau khi clone repository, mở PowerShell tại thư mục gốc
py -3.11 -m venv .venv
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
. .\07_scripts\setup\Set-Environment.ps1
```

Kết quả kỳ vọng: `M01_02_ENVIRONMENT_PASS`.

## 5. Khởi động và demo (dữ liệu đã có)

Đây là quy trình ưu tiên khi bảo vệ đồ án. Không cần chạy lại ETL.

```powershell
cd C:\Hoc_Tap_TLU\BigData\SMART_ENERGY_BIGDATA
.\.venv\Scripts\Activate.ps1
. .\07_scripts\setup\Set-Environment.ps1
```

Mở Docker Desktop, kiểm tra Engine rồi khởi động HDFS:

```powershell
docker info
.\09_infrastructure\hdfs\scripts\Start-HDFS.ps1
docker ps
docker exec smart-energy-namenode hdfs dfsadmin -safemode get
docker exec smart-energy-namenode hdfs dfs -ls /smart_energy
docker exec smart-energy-namenode hdfs dfs -count /smart_energy
docker exec smart-energy-namenode hdfs fsck /smart_energy
```

Hai container `smart-energy-namenode`, `smart-energy-datanode` phải chạy; Safe mode phải OFF. NameNode UI: http://localhost:9870.

Kiểm tra Gold Serving Snapshot và chạy Dashboard:

```powershell
Test-Path .\04_data\serving_hdfs\LARGE\gold
python -m streamlit run .\05_dashboard\app.py
```

Mở http://localhost:8501, chọn backend **HDFS**, profile **LARGE**. Nếu snapshot chưa có, thực hiện bước export ở mục 7 sau khi xác nhận HDFS Gold đầy đủ. Dashboard đọc snapshot LOCAL của HDFS Gold, không truy vấn trực tiếp HDFS trong mọi thao tác.

## 6. Sinh dữ liệu

| Profile | Công tơ | Bản ghi | Mục đích |
|---|---:|---:|---|
| DEV | 20 | 6.720 | Smoke test |
| TEST | 100 | 134.400 | Kiểm thử |
| SMALL | 200 | 576.000 | Benchmark |
| MEDIUM | 1.000 | 2.880.000 | Benchmark |
| LARGE | 2.000 | 5.760.000 | Quy mô đầy đủ |

```powershell
python .\03_src\generator\generate_v2.py --help
python .\03_src\generator\generate_v2.py --profile DEV --dry-run
$Stamp = Get-Date -Format yyyyMMdd_HHmmss
python -u -X utf8 .\03_src\generator\generate_v2.py --profile DEV --seed 42 --batch-size 5000 --output ".\04_data\_smoke\$Stamp"
```

Sinh bộ benchmark nếu các thư mục đích chưa tồn tại:

```powershell
python -u -X utf8 .\03_src\generator\generate_v2.py --profile SMALL --seed 42 --batch-size 100000 --output .\04_data\SMALL
python -u -X utf8 .\03_src\generator\generate_v2.py --profile MEDIUM --seed 42 --batch-size 100000 --output .\04_data\MEDIUM
python -u -X utf8 .\03_src\generator\generate_v2.py --profile LARGE --seed 42 --batch-size 100000 --output .\04_data\_benchmark\LARGE
python -u -X utf8 .\06_tests\integration\test_generator_v2.py
python -u -X utf8 .\03_src\storage\migrate_benchmark_data.py
```

Generator tạo `raw/reading.parquet`, `reference/meter.csv`, `reference/tariff.csv`, `ground_truth/anomaly.parquet`, `manifest.json`. Không ghi đè bộ dữ liệu đã có. Benchmark HDFS nằm tại `/smart_energy/benchmarks/generator_v2/`.

## 7. Chạy Batch Pipeline nghiệp vụ

**Điều kiện:** `04_data/LARGE` chứa bộ dữ liệu nghiệp vụ và manifest tương thích; HDFS đã sẵn sàng; các đường dẫn đích chưa tồn tại. Nếu khôi phục bản đã nghiệm thu, ưu tiên dùng dữ liệu backup. Nếu dùng Generator V2 để tạo bộ nghiệp vụ mới, phải kiểm định lại toàn bộ pipeline, không tái sử dụng kết quả M15 cũ. Tính tương thích end-to-end của source sau cleanup chưa được xác nhận.

Chạy từng lệnh và chỉ tiếp tục khi exit code bằng 0:

```powershell
python -u -X utf8 .\03_src\storage\migrate_raw_data.py --profile LARGE
python -u -X utf8 .\03_src\batch\bronze_hdfs_ingestion.py --profile LARGE
python -u -X utf8 .\03_src\batch\data_quality_hdfs.py --profile LARGE
python -u -X utf8 .\03_src\batch\consumption_hdfs.py --profile LARGE
python -u -X utf8 .\03_src\batch\business_aggregation_hdfs.py --profile LARGE
python -u -X utf8 .\03_src\batch\cost_hdfs.py --profile LARGE
python -u -X utf8 .\03_src\batch\anomaly_hdfs.py --profile LARGE
python -u -X utf8 .\03_src\storage\export_gold_serving.py --profile LARGE
python -u -X utf8 .\03_src\storage\export_serving_metadata.py
```

Các script bảo vệ dữ liệu đã tồn tại. Nếu gặp `FileExistsError`, kiểm tra manifest, đường dẫn và trạng thái trước khi thực hiện lại; không xóa dữ liệu HDFS để bỏ qua lỗi.

- Bronze: schema, metadata, partition.
- Silver: validation, dedup, quarantine, delta công tơ, công suất trung bình.
- Gold: tổng hợp điện năng, chi phí, peak demand và anomaly.
- Serving: đồng bộ Gold từ HDFS xuống LOCAL, sau đó DuckDB phục vụ Dashboard.

Công thức: `consumption_kwh = current_kwh_total - previous_kwh_total` cho khoảng đo hợp lệ; `average_kw = consumption_kwh / elapsed_hours`. Không cộng trực tiếp các chỉ số công tơ tích lũy để tính tiêu thụ.

## 8. Realtime Dashboard

Mở ba terminal tại thư mục gốc, kích hoạt môi trường ở mỗi terminal. Dùng cùng một run-id mới cho producer và consumer.

**Terminal 1 – Dashboard**

```powershell
python -m streamlit run .\05_dashboard\app.py
```

**Terminal 2 – Consumer**

```powershell
. .\07_scripts\setup\Set-Environment.ps1
python -u -X utf8 .\03_src\streaming\stream_processor.py --profile LARGE --run-id DEFENSE_001
```

**Terminal 3 – Producer** (sau khi consumer sẵn sàng)

```powershell
. .\07_scripts\setup\Set-Environment.ps1
python -u -X utf8 .\03_src\replay\event_replay.py --profile LARGE --rate 1000 --limit 30000 --run-id DEFENSE_001
```

Chọn Realtime Monitoring và run tương ứng nếu giao diện hỗ trợ. Các script này là thành phần nghiệp vụ tái sử dụng từ V1, cần giữ lại khi cleanup. Nguồn đọc LOCAL LARGE phải có sẵn.

## 9. Benchmark và kiểm thử

### M17 – Batch Benchmark

Điều kiện: dữ liệu S/M/L V2 trên HDFS và manifest M16 hợp lệ; có machine environment evidence.

```powershell
.\07_scripts\tools\Get-M17-Environment.ps1
python -u -X utf8 .\03_src\benchmark\batch_join_benchmark.py --profile ALL
python -u -X utf8 .\03_src\benchmark\analyze_batch_benchmark.py
.\07_scripts\tools\Complete-M17.ps1
```

### M18 – Streaming Benchmark

```powershell
python -u -X utf8 .\03_src\streaming\streaming_benchmark.py --rate ALL
python -u -X utf8 .\06_tests\integration\test_streaming_reliability.py
python -u -X utf8 .\03_src\streaming\analyze_streaming_benchmark.py
.\07_scripts\tools\Complete-M18.ps1
```

Fault injection có thể in stack trace `M18_INJECTED_POST_SINK_FAILURE` theo thiết kế. Chỉ nghiệm thu khi marker recovery PASS xuất hiện và script kết thúc thành công.

### Kiểm thử hồi quy sau cleanup

```powershell
python -m compileall -q .\03_src .\05_dashboard .\06_tests .\07_scripts
python -u -X utf8 .\06_tests\integration\test_dashboard_hdfs.py
```

Kiểm tra import, smoke test Generator (mục 6) và các CLI HDFS trước khi commit. Test Dashboard cần Gold snapshot đã được chuẩn bị. Các manifest lịch sử không thay thế kiểm thử lại source mới.

## 10. Kết quả thực nghiệm đã nghiệm thu

### Nghiệp vụ M15

| Chỉ số | Kết quả |
|---|---:|
| Raw readings | 5.760.000 |
| Clean readings | 5.702.400 |
| Quarantine | 57.600 |
| Valid intervals | 5.614.998 |
| Reading coverage | 99% |
| Điện năng tính được | 64.308.206,83 kWh |
| Chi phí mô phỏng | 142,57 tỷ VND |
| Peak demand quan sát | 8.177,49 kW |
| Gold datasets | 13 (390.800 dòng) |

### Batch M17

| Profile | SortMergeJoin (s) | BroadcastHashJoin (s) | Speedup | Giảm runtime |
|---|---:|---:|---:|---:|
| SMALL | 1,556 | 0,959 | 1,623x | 38,38% |
| MEDIUM | 2,057 | 1,371 | 1,500x | 33,35% |
| LARGE | 3,088 | 2,518 | 1,226x | 18,45% |

18 lần đo, 6 warm-up, 24/24 đối soát; thời gian là median của truy vấn cụ thể, không phải toàn bộ ETL.

### Streaming M18

| Chỉ số | RATE 100 | RATE 1000 |
|---|---:|---:|
| Input | 12.000 | 12.000 |
| Unique sink events | 11.894 | 11.894 |
| Actual replay (events/s) | 100,00 | 999,95 |
| Effective throughput (events/s) | 94,33 | 651,28 |
| P95 latency (s) | 7,391 | 6,532 |
| Maximum observed backlog | 1.000 | 7.000 |
| Final backlog | 0 | 0 |

Reliability: 30/30; M18 Final Acceptance: 122/122. Evidence tại `06_tests/evidence/M15` đến `M18`. Một số evidence runtime không nằm trong Git và cần backup riêng.

## 11. Kịch bản bảo vệ (10 phút)

| Thời gian | Nội dung |
|---|---|
| 1 phút | Kiến trúc và mục tiêu |
| 1 phút | NameNode UI, container và HDFS inventory |
| 3 phút | Dashboard: tiêu thụ, khu vực, peak, cost, anomaly, quality |
| 2 phút | Realtime producer và consumer |
| 1 phút | Batch benchmark và Execution Plan |
| 1 phút | Streaming latency, throughput, backlog |
| 1 phút | Watermark, checkpoint, fault recovery và giới hạn |

Khởi động Docker, HDFS và dashboard trước buổi bảo vệ; dùng dữ liệu đã nghiệm thu. Mở các biểu đồ HTML trong `06_tests/evidence/M17/charts` và `M18/charts` nếu có trên máy.

## 12. Dừng hệ thống an toàn

Dừng producer, consumer và Streamlit bằng Ctrl+C ở từng terminal, sau đó:

```powershell
.\09_infrastructure\hdfs\scripts\Stop-HDFS.ps1
```

Không dùng `docker compose down -v`, `docker volume prune` hoặc format NameNode để xử lý lỗi thông thường: có thể làm mất dữ liệu.

## 13. Xử lý lỗi thường gặp

| Lỗi | Cách kiểm tra |
|---|---|
| Docker Engine unavailable | Mở Docker Desktop, kiểm tra `docker info` |
| Connection refused localhost:9000 | Kiểm tra container, port, Safe Mode và cấu hình HDFS |
| Java gateway exited | Kiểm tra Java 11, JAVA_HOME, môi trường Python và Hadoop native binaries |
| Gold snapshot missing | Kiểm tra HDFS Gold và chạy export nếu đích chưa có |
| Destination already exists | Giữ dữ liệu, kiểm tra manifest; không xóa tự động |
| Current batch is falling behind | Batch vượt trigger interval; quan sát backlog và drain, không tự coi là mất dữ liệu |
| Missing module sau cleanup | Kiểm tra import dùng chung và phục hồi từ backup nếu cần |

## 14. Git và giới hạn triển khai

Không commit `.venv/`, `04_data/`, `08_logs/`, checkpoint, ZIP backup, khóa bí mật hoặc Docker volumes. Kiểm tra `git status --short`, `git diff --cached --stat`, `git diff --cached --check` và nội dung staged trước khi push. Không force push hoặc xóa lịch sử để làm sạch repository.

- Spark local[4], HDFS một DataNode, replication 1; chưa chứng minh chịu lỗi vật lý hoặc scaling nhiều máy.
- File-based Structured Streaming thay Kafka cần phù hợp với yêu cầu giảng viên.
- Benchmark streaming ngắn, chưa chứng minh duy trì xử lý 1.000 events/s; latency đo trước khi hoàn tất commit sink.
- V2 là phiên bản mục tiêu sau cleanup; tag và trạng thái release chỉ được xác nhận sau khi kiểm thử và commit thực tế.

---
Nguyễn Bá Kỳ – A44915 – TI35CL02 – Đại học Thăng Long.
