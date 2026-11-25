# 0001 Mimari: batch, streaming ve tablo formatı

Durum: Önerildi
Tarih: 23 Kasım 2026

## Bağlam

<!-- Kararı gerektiren durum: kaynaklar, tüketiciler, gecikme ihtiyaçları ve kısıtlar. -->

## Karar

Aylk dosyalar batch olarak bronze, silver ve gold katmanlarından geçer. Geçiş olayları Kafka ve Structured Streaming ile aynı kataloğa yazılır. Tablo formatı Iceberg, katalog Polaris olur.

## Gerekçe

Aylık rapor bir gün gecikmeyi kabul eder.
Durak yoğunluğu en geç 5 dakikada güncellenir.
DuckDB ve Spark aynı tabloları okur ve yazar.

## Sonuçlar

<!-- Kararın getirdiği iş, maliyet ve risk. -->
