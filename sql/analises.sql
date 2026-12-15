-- 1. Resumo do ano
SELECT COUNT(*) AS voos_previstos,
       SUM(CASE WHEN situacao = 'Cancelado' THEN 1 ELSE 0 END) AS cancelados,
       ROUND(100 * AVG(CASE WHEN situacao = 'Cancelado' THEN 1 ELSE 0 END), 2) AS pct_cancelados,
       ROUND(100 * AVG(chegou_atrasado), 2) AS pct_atrasados
FROM fato_voos;

-- 2. Companhias com mais atraso (mínimo de 1.000 voos realizados)
SELECT c.companhia,
       SUM(a.voos_realizados) AS voos_realizados,
       ROUND(100 * SUM(a.voos_atrasados) / SUM(a.voos_realizados), 1) AS pct_atrasados,
       ROUND(SUM(a.soma_atraso_chegada_min) / SUM(a.voos_realizados), 1) AS atraso_medio_min
FROM agg_pontualidade_mensal a
JOIN dim_companhia c ON c.sk_companhia = a.sk_companhia
GROUP BY c.companhia
HAVING SUM(a.voos_realizados) >= 1000
ORDER BY pct_atrasados DESC
LIMIT 5;

-- 3. Atraso por período do dia
SELECT CASE WHEN HOUR(partida_prevista) < 12 THEN '1. manhã'
            WHEN HOUR(partida_prevista) < 18 THEN '2. tarde'
            ELSE '3. noite' END AS periodo,
       COUNT(*) AS voos,
       ROUND(100 * AVG(chegou_atrasado), 1) AS pct_atrasados
FROM fato_voos
GROUP BY 1
ORDER BY 1;

-- 4. Atraso com e sem chuva
SELECT CASE WHEN chuva_mm > 0 THEN 'com chuva' ELSE 'sem chuva' END AS clima,
       COUNT(*) AS voos,
       ROUND(100 * AVG(chegou_atrasado), 1) AS pct_atrasados,
       ROUND(100 * AVG(CASE WHEN situacao = 'Cancelado' THEN 1 ELSE 0 END), 1) AS pct_cancelados
FROM fato_voos
WHERE chuva_mm IS NOT NULL
GROUP BY 1
ORDER BY 1
