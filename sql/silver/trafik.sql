
.pager off
-- Oturum 4 ödevi | Trafik silver tablosu: Ocak'ın backfill'i ve API'nin iki günü
-- Çalıştırma: DuckDB'de .read sql/silver/trafik.sql
-- Dosya kendi başına çalışır: kullandığı görünümü ve tabloyu kendisi tanımlar.
-- Dosya ikinci kez çalıştığında tablo değişmez: satır sayısı, araç toplamı ve snapshot sayısı aynı kalır.
-- Dosya lake.silver.trafik tablosunu silmez; tablo yoksa kurar.
-- Ödevin adımları ödev belgesinde ve oturumlar/04/OKU-BENI.md dosyasının "Ödev" bölümündedir.



-- Adım 1: API yanıtlarının tipli görünümü. veri/api/trafik_1_subat ve veri/api/trafik_2_subat klasörlerinin
-- bütün dosyalarını okur.


CREATE OR REPLACE VIEW trafik_api AS
SELECT
    api.records.DATE_TIME::TIMESTAMP AS DATE_TIME,
    api.records.GEOHASH::VARCHAR AS GEOHASH,
    api.records.LATITUDE::DOUBLE AS LATITUDE,
    api.records.LONGITUDE::DOUBLE AS LONGITUDE,
    api.records.MINIMUM_SPEED::BIGINT AS MINIMUM_SPEED,
    api.records.MAXIMUM_SPEED::BIGINT AS MAXIMUM_SPEED,
    api.records.AVERAGE_SPEED::BIGINT AS AVERAGE_SPEED,
    api.records.NUMBER_OF_VEHICLES::BIGINT AS NUMBER_OF_VEHICLES,
    parse_filename(api.filename) AS _kaynak_dosya,
    strptime(
        left(parse_filename(api.filename), 16),
        '%Y-%m-%dT%H-%M'
    ) AS _cekim_zamani
FROM (
    SELECT
        filename,
        unnest(result.records) AS records
    FROM read_json_auto(
        'veri/api/trafik_*_subat/*.json',
        filename = true
    )
) AS api;



-- Adım 2: silver trafik tablosu. Yoksa kurulur.
CREATE TABLE IF NOT EXISTS lake.silver.trafik (
    DATE_TIME TIMESTAMP,
    GEOHASH VARCHAR,
    LATITUDE DOUBLE,
    LONGITUDE DOUBLE,
    MINIMUM_SPEED BIGINT,
    MAXIMUM_SPEED BIGINT,
    AVERAGE_SPEED BIGINT,
    NUMBER_OF_VEHICLES BIGINT,
    _kaynak_dosya VARCHAR,
    _cekim_zamani TIMESTAMP
);

-- Adım 3: Ocak'ın backfill'i. lake.bronze.trafik tablosunun Ocak satırları MERGE ile gelir.
MERGE INTO lake.silver.trafik AS h
USING (
    SELECT
        DATE_TIME,
        GEOHASH,
        LATITUDE,
        LONGITUDE,
        MINIMUM_SPEED,
        MAXIMUM_SPEED,
        AVERAGE_SPEED,
        NUMBER_OF_VEHICLES,
        _kaynak_dosya,
        _yukleme_zamani::TIMESTAMP AS _cekim_zamani
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY DATE_TIME, GEOHASH
                ORDER BY _yukleme_zamani DESC
            ) AS sira
        FROM lake.bronze.trafik
        WHERE _kaynak_dosya = 'trafik_2024_01.csv.gz'
    )
    WHERE sira = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME
AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani THEN
    UPDATE SET
        LATITUDE = k.LATITUDE,
        LONGITUDE = k.LONGITUDE,
        MINIMUM_SPEED = k.MINIMUM_SPEED,
        MAXIMUM_SPEED = k.MAXIMUM_SPEED,
        AVERAGE_SPEED = k.AVERAGE_SPEED,
        NUMBER_OF_VEHICLES = k.NUMBER_OF_VEHICLES,
        _kaynak_dosya = k._kaynak_dosya,
        _cekim_zamani = k._cekim_zamani
WHEN NOT MATCHED THEN
    INSERT BY NAME;


-- Adım 4: API kayıtları MERGE ile gelir.
MERGE INTO lake.silver.trafik AS h
USING (
    SELECT
        DATE_TIME,
        GEOHASH,
        LATITUDE,
        LONGITUDE,
        MINIMUM_SPEED,
        MAXIMUM_SPEED,
        AVERAGE_SPEED,
        NUMBER_OF_VEHICLES,
        _kaynak_dosya,
        _cekim_zamani
    FROM (
        SELECT
            *,
            ROW_NUMBER() OVER (
                PARTITION BY DATE_TIME, GEOHASH
                ORDER BY _cekim_zamani DESC
            ) AS sira
        FROM trafik_api
    )
    WHERE sira = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME
AND h.GEOHASH = k.GEOHASH
WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani THEN
    UPDATE SET
        LATITUDE = k.LATITUDE,
        LONGITUDE = k.LONGITUDE,
        MINIMUM_SPEED = k.MINIMUM_SPEED,
        MAXIMUM_SPEED = k.MAXIMUM_SPEED,
        AVERAGE_SPEED = k.AVERAGE_SPEED,
        NUMBER_OF_VEHICLES = k.NUMBER_OF_VEHICLES,
        _kaynak_dosya = k._kaynak_dosya,
        _cekim_zamani = k._cekim_zamani
WHEN NOT MATCHED THEN
    INSERT (
        DATE_TIME,
        GEOHASH,
        LATITUDE,
        LONGITUDE,
        MINIMUM_SPEED,
        MAXIMUM_SPEED,
        AVERAGE_SPEED,
        NUMBER_OF_VEHICLES,
        _kaynak_dosya,
        _cekim_zamani
    )
    VALUES (
        k.DATE_TIME,
        k.GEOHASH,
        k.LATITUDE,
        k.LONGITUDE,
        k.MINIMUM_SPEED,
        k.MAXIMUM_SPEED,
        k.AVERAGE_SPEED,
        k.NUMBER_OF_VEHICLES,
        k._kaynak_dosya,
        k._cekim_zamani
    );

-- Adım 5: kontrol. Güne göre satır ve araç sayısı.
SELECT
    CASE
        WHEN DATE_TIME < TIMESTAMP '2024-02-01 00:00:00' THEN 'Ocak'
        ELSE day(DATE_TIME)::VARCHAR || ' Şubat'
    END AS donem,
    COUNT(*) AS kayit,
    SUM(NUMBER_OF_VEHICLES) AS arac
FROM lake.silver.trafik
GROUP BY donem
ORDER BY
    CASE
        WHEN donem = 'Ocak' THEN 0
        ELSE CAST(split_part(donem, ' ', 1) AS INTEGER)
    END;
