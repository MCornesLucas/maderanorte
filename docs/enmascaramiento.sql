-- Enmascaramiento dinámico de datos (DDM) en el SQL analytics endpoint de lh_gold.
-- No viaja con Git ni con el deployment pipeline: correrlo a mano en DEV y en PROD
-- (lh_gold → SQL analytics endpoint → New SQL query). Aplicado el 20/12/2026 en ambos.
--
-- Afecta a quien consulta el SQL endpoint sin permiso UNMASK. Los administradores del
-- workspace y el modelo semántico (que refresca con las credenciales del dueño) ven el dato real.

ALTER TABLE dbo.dim_cliente  ALTER COLUMN nombre       ADD MASKED WITH (FUNCTION = 'partial(2,"xxxx",0)');
ALTER TABLE dbo.fact_pedidos ALTER COLUMN valor_usd    ADD MASKED WITH (FUNCTION = 'default()');
ALTER TABLE dbo.fact_pedidos ALTER COLUMN precio_lista ADD MASKED WITH (FUNCTION = 'default()');

-- Ver qué columnas están enmascaradas:
-- SELECT OBJECT_NAME(object_id) AS tabla, name AS columna, masking_function FROM sys.masked_columns;

-- Dar acceso al dato real a un usuario:
-- GRANT UNMASK TO [usuario@dominio.com];

-- Quitar el enmascaramiento:
-- ALTER TABLE dbo.dim_cliente ALTER COLUMN nombre DROP MASKED;
