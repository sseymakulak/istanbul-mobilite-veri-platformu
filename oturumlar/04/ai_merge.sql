-- Oturum 4 | AI'ın MERGE'ü
-- AI asistanının yazdığı MERGE INTO lake.silver.trafik_ai ifadesi bu satırların altına yapıştırılır.
-- Dosya kaydedilir (Ctrl+S) ve test dosyası çalışır: .read oturumlar/04/b3_ai_testi.sql


-- Oturum 4 | AI'ın MERGE'ü
-- AI asistanının yazdığı MERGE INTO lake.silver.trafik_ai ifadesi bu satırların altına yapıştırılır.
-- Dosya kaydedilir (Ctrl+S) ve test dosyası çalışır: .read oturumlar/04/b3_ai_testi.sql

MERGE INTO lake.silver.trafik_ai AS h
USING (
    SELECT *
    FROM trafik_api
    QUALIFY ROW_NUMBER() OVER (
        PARTITION BY DATE_TIME, GEOHASH
        ORDER BY _cekim_zamani DESC
    ) = 1
) AS k
ON h.DATE_TIME = k.DATE_TIME
AND h.GEOHASH = k.GEOHASH

WHEN MATCHED AND k._cekim_zamani > h._cekim_zamani
THEN UPDATE SET
    LATITUDE = k.LATITUDE,
    LONGITUDE = k.LONGITUDE,
    MINIMUM_SPEED = k.MINIMUM_SPEED,
    MAXIMUM_SPEED = k.MAXIMUM_SPEED,
    AVERAGE_SPEED = k.AVERAGE_SPEED,
    NUMBER_OF_VEHICLES = k.NUMBER_OF_VEHICLES,
    _kaynak_dosya = k._kaynak_dosya,
    _cekim_zamani = k._cekim_zamani

WHEN NOT MATCHED
THEN INSERT BY NAME;
