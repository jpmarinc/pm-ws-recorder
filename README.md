# pm-ws-recorder

Grabador de data publica de mercado: top-of-book de los mercados "Up or Down"
5-min de Polymarket (CLOB WS) + bookTicker de Binance (BTC/ETH/SOL/XRP), con
timestamps locales, para research de microestructura.

Corre en GitHub Actions (repo publico = runners gratis): un job cada 5 horas
graba un tramo de 5h18m y sube la data como artifact (`ws-<run_id>`, retencion
30 dias). Sin claves: ambos feeds son publicos. Grabacion activa hasta
2026-09-02 14:00 UTC (`END_UTC` en el workflow).

Salida por tramo: `binance_YYYYMMDD_HH.jsonl` (bid/ask cuando cambia el mid) y
`clob_YYYYMMDD_HH.jsonl` (`et:"top"` best bid/ask dedupeado por token UP,
`et:"trade"` ultimos trades con fee).
