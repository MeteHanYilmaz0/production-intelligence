# PROJECT BRAIN — Production Intelligence Platform

Bu dosya proje kararları için ana referans noktasıdır. Proje geliştirilirken mimari, kapsam, öncelik ve cevaplar bu belgeye göre hizalanır.

## 1. Project Goal

AI destekli, dağıtık sistemlerde anomaly detection ve root cause analysis yapan platform.

Platformun amacı:

- Dağıtık transaction akışlarını gözlemlenebilir hale getirmek
- Raw telemetry verilerini anlamlı operasyonel sinyallere dönüştürmek
- Anomalileri tespit etmek
- Muhtemel root cause kategorisini çıkarmak
- Incident durumlarını mühendislerin anlayacağı şekilde açıklamak ve özetlemek

## 2. Core Concept

Sistem, raw telemetry verilerini alır:

- Log
- Metric
- Trace
- Queue stats
- Deployment event
- Infra event

Bu veriler normalize edilir, transaction flow'ları reconstruct edilir ve anomaly detection pipeline üzerinden değerlendirilir.

Temel düşünce:

```text
Raw Telemetry
-> Transaction Reconstruction
-> Feature Extraction
-> Baseline Modeling
-> Anomaly Scoring
-> Root Cause Inference
-> LLM Explanation / Incident Summary
```

## 3. Architecture Overview

Mimari aşağıdaki bileşenlerden oluşur:

- API Gateway
- User Service
- Transaction Service
- Message Queue
- Integration Worker
- External Provider Mock
- Telemetry Layer
- Anomaly Engine
- LLM Layer
- Dashboard

Bu mimari değiştirilmeyecek. Yeni servis eklemek, servis çıkarmak veya temel teknolojileri değiştirmek ancak açıkça istenirse yapılacak.

## 4. Data Flow

Ana transaction akışı:

```text
Client
-> API Gateway
-> User Service
-> Transaction Service
-> Message Queue
-> Integration Worker
-> External Provider Mock
-> Transaction Status Update
```

Beklenen işlem sırası:

1. Client transaction oluşturur.
2. API Gateway isteği alır.
3. User Service kullanıcıyı doğrular.
4. Transaction Service transaction kaydını oluşturur.
5. Transaction Service queue event publish eder.
6. Integration Worker queue event consume eder.
7. Integration Worker External Provider Mock'u çağırır.
8. Integration Worker transaction status update eder.

## 5. Telemetry Sources

Desteklenen telemetry kaynakları:

- Logs
- Metrics
- Traces
- Queue stats
- Deployment events
- Infra events

OpenTelemetry ana telemetry standardıdır. Servisler trace, metric ve log üretir. Queue, deployment ve infra sinyalleri anomaly engine tarafından değerlendirilebilir formata normalize edilir.

## 6. Anomaly Types

Desteklenecek anomaly tipleri:

- Latency anomaly
- Dependency anomaly
- Queue anomaly
- Deployment regression
- Infrastructure anomaly

Her anomaly tipi evidence üretmelidir. Evidence, root cause inference ve LLM explanation layer için kullanılabilir olmalıdır.

## 7. Detection Approach

Detection yaklaşımı hybrid olacaktır:

- Rule-based detection
- Statistical anomaly detection
- Flow validation

Yaklaşım prensipleri:

- Deterministic durumlarda rule-based detection kullanılacak.
- Davranışsal sapmalar için statistical anomaly detection kullanılacak.
- Transaction dependency sırası için flow validation kullanılacak.
- MVP aşamasında anlaşılır, debug edilebilir ve genişletilebilir modeller tercih edilecek.

## 8. AI Components

AI bileşenleri:

- Behavioral anomaly detection
- LLM explanation layer
- Incident summarization

LLM Layer, anomaly evidence ve transaction flow üzerinden doğal dil açıklama üretir. LLM erişimi yoksa deterministic fallback summary kullanılabilir; bu fallback mimariyi değiştirmez, sadece lokal geliştirme için çalışabilirlik sağlar.

## 9. Root Cause Categories

Root cause kategorileri:

- external_dependency_issue
- queue_consumer_failure
- deployment_regression
- internal_service_degradation
- traffic_spike

Not: Mevcut teknik scaffold içinde infrastructure anomaly desteği için `infrastructure_failure` kategorisi de uygulanmış durumda. Proje beynindeki ana karar seti yukarıdaki kategorilerdir; mevcut implementasyondaki ek kategori, daha önce belirlenen infrastructure anomaly gereksinimiyle uyumluluk için korunur.

## 10. Tech Stack

Zorunlu teknoloji seti:

- FastAPI
- RabbitMQ
- OpenTelemetry
- PostgreSQL
- scikit-learn
- React / Next.js
- Docker Compose

Bu teknolojiler keyfi olarak değiştirilmeyecek.

## 11. Constraints

Proje kısıtları:

- Mimari değiştirilmeyecek.
- Gereksiz complexity eklenmeyecek.
- MVP önce tamamlanacak.
- Üretim kalitesine yakın ama portfolyo/staj projesi ölçeğine uygun kararlar alınacak.
- Kod ve dokümantasyon, anomaly detection ve root cause analysis amacına hizmet edecek.
- Yeni abstraction yalnızca gerçek tekrar veya karmaşıklığı azaltıyorsa eklenecek.
- Cevaplar Türkçe verilecek.

## 12. Current State

Mevcut durum:

- Repository scaffold oluşturuldu.
- Demo distributed system servisleri eklendi:
  - API Gateway
  - User Service
  - Transaction Service
  - Integration Worker
  - External Provider Mock
- RabbitMQ tabanlı transaction event akışı eklendi.
- PostgreSQL schema eklendi.
- OpenTelemetry collector, Prometheus ve Grafana konfigürasyonları eklendi.
- Telemetry normalizer ve correlator servisleri eklendi.
- OpenTelemetry Collector trace/log sinyallerini telemetry-normalizer'a OTLP HTTP exporter ile gönderiyor.
- Telemetry Normalizer gerçek OTLP protobuf trace/log payloadlarını parse edip `telemetry_events` tablosuna kalıcı yazıyor.
- OTLP trace/log attribute alanlarından `correlation_id` ve geçerli UUID formatındaki `transaction_id` çıkarılıp durable store kolonlarına yazılıyor.
- Anomaly Engine transaction değerlendirmesinde durable trace/log kayıtlarını `telemetry_evidence` olarak feature çıktısına ekliyor.
- Normalizer self-observability varsayılan kapalı tutuldu; böylece collector -> normalizer -> collector döngüsü engellendi.
- Anomaly Engine modülleri eklendi:
  - Reconstruction
  - Feature pipeline
  - Detectors
  - Scoring
  - Root cause inference
- Latency detector sabit eşiklerden rolling baseline mantığına geçirildi.
- Provider latency ve transaction duration için DB geçmişinden per-service baseline hesaplanıyor.
- Anomaly scoring çoklu sinyal ağırlıklı hale getirildi:
  - latency
  - queue depth
  - error rate
  - retry count
- Final anomaly score artık `0–1` aralığında üretiliyor.
- Anomaly evaluate response içinde `baseline_status` dönüyor.
- Transaction Service outbox pattern temeline geçirildi; transaction event önce DB outbox'a yazılıyor, publisher thread RabbitMQ'ya gönderiyor.
- Integration Worker retry policy, retry count metadata, duplicate guard ve DLQ declaration desteği aldı.
- Dashboard anomaly detail görünümü eklendi:
  - signal breakdown
  - score weights
  - evidence
  - root cause
- Dashboard operasyon görünümü eklendi:
  - RabbitMQ queue/DLQ health
  - DLQ sample messages
  - outbox pending/published/failed counts
  - incident listesi ve acknowledge/resolve aksiyonları
- Transaction Service outbox observability endpointi eklendi: `/outbox/status`.
- Dashboard Backend queue observability endpointi eklendi: `/queues/status`.
- Anomaly Engine incident grouping ve lifecycle endpointleri eklendi:
  - `/incidents/recent`
  - `/incidents/{incident_id}/status`
- Incident grouping confidence/time-window/evidence fingerprint mantığıyla güçlendirildi.
- Anomaly Engine root cause ve incident grouping Prometheus metrikleri eklendi.
- Grafana dashboard panelleri güncellendi:
  - request rate
  - p95 latency
  - consumer status
  - queue/DLQ depth
  - outbox status
  - anomaly count
  - root cause distribution
  - incident grouping
  - LLM usage
- Integration test suite eklendi:
  - health checks
  - normal flow
  - flow reconstruction
  - normal anomaly false-positive check
  - provider slowdown anomaly
  - provider outage retry/DLQ check
  - queue consumer crash DLQ/restart recovery check
  - deployment regression anomaly
  - infrastructure anomaly
  - outbox, queue status ve incident lifecycle checks
  - OTLP trace/log durable ingest checks
  - reset sonrası normal flow
- Failure scenario reset akışı simülasyon deployment/infra eventlerini temizleyecek şekilde güncellendi.
- Deployment regression detection için transaction duration hesabı transaction başlangıç zamanını da kapsayacak şekilde düzeltildi.
- Root cause inference önceliği anomaly tipine göre iyileştirildi; infrastructure anomaly artık eski deployment eventleri yüzünden deployment regression olarak sınıflandırılmıyor.
- CI workflow eklendi:
  - Python compile
  - Docker Compose config validation
  - frontend build
- LLM explanation ve incident summarization layer eklendi.
- LLM layer `LLM_API_KEY` ile OpenAI-compatible gerçek LLM çağrısı yapacak şekilde güncellendi.
- LLM layer için `LLM_BASE_URL`, `LLM_MODEL` ve `LLM_TIMEOUT_SECONDS` ortam değişkenleri eklendi.
- LLM API key yoksa endpoint formatını bozmadan deterministic fallback korunuyor.
- React dashboard starter uygulaması eklendi.
- Failure injection endpointleri eklendi:
  - External provider slowdown
  - External provider outage
  - Queue consumer crash
  - Deployment regression simulation
  - Infrastructure failure simulation
- Docker Compose config doğrulandı.
- Python syntax compile kontrolü başarılı.
- Docker stack başlatıldı ve genişletilmiş integration test suite başarıyla çalıştırıldı.

## 13. Next Steps

TODO listesi:

- Anomaly Engine çıktılarının DB'ye doğru yazıldığını daha ayrıntılı assertionlarla kontrol et.
- Dashboard üzerinden transaction flow ve anomaly kayıtlarını doğrula.
- Grafana dashboard panellerini demo sırasında canlı metriklerle kontrol et.
- Baseline modeling tarafını servis bazlı ve zaman pencereli hale getir.
- Rolling baseline için minimum history/warmup politikasını test senaryolarıyla netleştir.
- Weighted scoring eşiklerini daha fazla failure scenario ile kalibre et.
- Incident close policy ve incident summary persistence mantığını güçlendir.
- LLM promptlarını evidence odaklı iyileştir.
- Gerçek LLM API key ile canlı explanation/summarization testi yap.
- README ve proje sunum dokümanlarını güncelle.

## Operating Rule

Bu projeyle ilgili sonraki çalışmalarda varsayılan hareket tarzı:

1. Önce bu proje beynindeki mimari ve kısıtlar kontrol edilir.
2. Mimari değiştirilmez.
3. MVP'nin çalışır hale gelmesi önceliklendirilir.
4. Cevaplar Türkçe verilir.
5. Kod değişikliği gerekiyorsa mevcut repo yapısı ve teknoloji seti korunur.
