# 0001 Mimari: batch, streaming ve tablo formatı

Durum: Önerildi
Tarih: 23 Kasım 2026

## Bağlam

Platformun iki tür kaynağı var: İBB'nin aylık CSV dosyaları (toplu ulaşım ve trafik yoğunluğu) ve kart geçişlerinden sürekli gelen olaylar.
İlk iki tüketicinin gecikme ihtiyacı farklı: aylık hat raporu ay kapandıktan sonra bir gün içinde hazır olmalı, durak yoğunluğu ise en geç 5 dakikalık veriyle güncellenmeli.
Aynı tablolara DuckDB, Spark ve Structured Streaming erişecek; tablolar tek kopya olarak durmalı ve motorlar arasında kopyalanmamalı.
Lab ortamı 2 çekirdek ve 8 GB bellekli tek bir Codespace olduğu için sürekli çalışan bileşen sayısı az tutulmalı.

## Karar

Aylık dosyalar batch olarak bronze, silver ve gold katmanlarından geçer. Geçiş olayları Kafka ve Structured Streaming ile aynı kataloğa yazılır. Tablo formatı Iceberg, katalog Polaris olur.

## Gerekçe

Aylık rapor bir gün gecikmeyi kabul eder.
Durak yoğunluğu en geç 5 dakikada güncellenir.
DuckDB ve Spark aynı tabloları okur ve yazar.

## Sonuçlar

İş: Batch yolu için bronze, silver ve gold dönüşümleri (SQL, dbt, Spark) ve bunları zamanlayan Airflow akışı kurulur; streaming yolu için Kafka ve Structured Streaming işi kurulur.
Maliyet: Batch işler ayda bir ve birkaç dakika çalışır; streaming işi gün boyu açık kalır ve sürekli kaynak tüketir, bu yüzden yalnızca 5 dakikalık gecikme gereken veride kullanılır.
Risk: İki yol aynı kataloğa yazdığı için şema değişiklikleri iki tarafta birlikte yönetilmelidir. Polaris çalışmazsa hiçbir motor tabloları bulamaz; katalog tek kritik bileşendir.