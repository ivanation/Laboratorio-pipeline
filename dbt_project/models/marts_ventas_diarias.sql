
-- Modelo dbt: Agregación final
SELECT 
    fecha,
    COUNT(id) as total_transacciones,
    SUM(monto) as total_ventas
FROM {{ source('main', 'silver_transacciones') }}
GROUP BY fecha
ORDER BY fecha