# Prueba técnica — Ingesta de Padrón Reducido del RUC en un Lakehouse AWS (Glue + Iceberg)

## 1. Contexto

La empresa está construyendo un lakehouse en AWS sobre Apache Iceberg, con un modelo de capas inspirado en Data Vault 2.0 (Bronze / Raw y Silver / Raw Vault, con Business Vault opcional en una capa posterior). Esta prueba evalúa principalmente **qué tan rápido y con qué criterio se adapta el candidato a un patrón de modelado que probablemente no conoce todavía**, más que si domina Data Vault de antemano.

## 2. Objetivo de la prueba

Implementar con **AWS Glue** la carga de un subconjunto del **Padrón Reducido del RUC** de SUNAT (solo el **Listado General de RUC**, ver sección 3) hasta dejarlo disponible como tablas **Apache Iceberg** en dos capas:

- **Bronze (Raw):** ingesta cruda del archivo fuente.
- **Silver (Raw Vault):** modelo Hub / Satellite / Link derivado del Bronze. Business Vault es opcional.

No se requiere orquestador. Los jobs de Glue se ejecutan manualmente desde la consola de AWS.

**No se espera conocimiento previo de Data Vault 2.0.** Es válido y esperado que el candidato:
- Busque documentación pública sobre el patrón Hub/Satellite/Link.
- Use un asistente de IA para entender los conceptos o para ayudarse a escribir código.
- Nos escriba con preguntas de aclaración si algo del enunciado no queda claro.

Lo que se observa no es si ya sabía qué es un Hub, sino qué tan bien entendió el concepto nuevo y qué tan razonable es la forma en que lo aplicó a este caso concreto.

## 3. Fuente de datos

- Referencia del origen: https://orientacion.sunat.gob.pe/padron-reducido-del-ruc-para-descarga (Listado General de RUC).
- **Campos del Listado General:** RUC, Nombre o Razón Social, Estado del contribuyente, Condición de domicilio, Ubigeo, Domicilio fiscal.
- **Fuera de alcance:** el Listado de Dirección de Local Anexo.
- **La empresa entrega un subconjunto del archivo** (aprox. 300,000 a 800,000 registros), en vez de pedirle al candidato que descargue y procese el padrón completo (que es del orden de millones de filas). Este rango es intencional: ya no cabe cómodo en memoria de un solo nodo, obliga a decisiones reales de particionado/Spark, y una corrida completa en Glue con 2-4 workers G.1X toma minutos (no horas), permitiendo iterar varias veces dentro del tiempo de la prueba sin que el costo/tiempo de ejecución domine la experiencia.
- El candidato debe igual inspeccionar el archivo entregado (delimitador, encoding, si trae encabezado, calidad de los datos) antes de diseñar — eso sigue siendo parte de la prueba, solo que sobre un archivo más manejable.

## 4. Arquitectura esperada

- **Almacenamiento:** S3, con una convención de rutas razonable entre capas (p. ej. `s3://<bucket>/bronze/...` y `s3://<bucket>/silver/...`).
- **Catálogo:** AWS Glue Data Catalog, tablas registradas como Iceberg, consultables desde Athena.
- **Cómputo:** AWS Glue Jobs (Python Shell o Spark, a criterio del candidato).
- **Ejecución:** manual desde la consola de Glue.

## 5. Requisitos por capa

### 5.1 Bronze (Raw)

- Una tabla Iceberg con la ingesta cruda del listado general (append-only, sin transformar el dato de negocio).
- **Tipado básico de columnas** (por ejemplo, RUC como string de longitud fija, no todo como texto libre sin tipar). Esto no es un extra de calidad de código: sin tipado consistente no se puede construir después una llave de negocio hasheada de forma confiable, así que es una precondición del reto, no una buena práctica opcional.
- No es necesario resolver duplicados, reintentos seguros ni escenarios de re-ejecución — el foco de esta prueba no es la robustez operacional, sino que la carga y la transformación posterior funcionen correctamente sobre una corrida.

### 5.2 Silver (Raw Vault)

- Construir el modelo Hub(s) / Satellite(s) / Link(s) que el candidato considere necesarios a partir del análisis de la fuente (ver sección 6).
- Las llaves de negocio deben resolverse con algún esquema de hash (no es necesario que sea el más óptimo, pero sí consistente).
- **Los Satellite(s) y Link(s) deben escribirse con `MERGE`/upsert real sobre la tabla Iceberg, no con un overwrite completo de la tabla en cada corrida.** Esto es parte del propio patrón Raw Vault, no una práctica de producción aparte: sin upsert real no hay historia de Satellite ni SCD1/SCD2 posible, y el modelo se reduce a una tabla estática con otro nombre.
- Indicar, aunque sea de forma breve, si cada tabla es SCD1 o SCD2 — no hace falta un documento extenso justificándolo, basta con que quede claro en el código o en un comentario/README corto por qué lo decidió así.
- **Manejo mínimo de filas con datos faltantes o inválidos** (por ejemplo, RUC nulo o vacío en alguna fila, que va a pasar en un dato real): el job no debe caerse por esto. Basta con un filtro simple o un conteo de cuántas filas se descartaron — no se pide un framework de manejo de errores.
- Business Vault: opcional, no se penaliza si no se implementa.

## 6. Lo que el candidato debe resolver por su cuenta

Se espera que, al investigar el patrón Hub/Satellite/Link y analizar el archivo, el candidato llegue a una postura sobre preguntas como:

- ¿Cuál es la llave de negocio natural (Hub)?
- ¿Qué atributos van en el/los Satellite(s)?
- ¿El campo Ubigeo es un atributo más, o representa una relación con una entidad de ubicación (Hub + Link)? Ambas resoluciones son válidas; lo que se evalúa es que el candidato note la ambigüedad y decida algo razonado, no que llegue a "la respuesta correcta".

No hace falta que documente esto en un archivo aparte — puede quedar reflejado en cómo nombra y estructura sus tablas, en comentarios del código, o explicarlo directamente en la conversación de revisión.

## 7. Estándares técnicos — qué NO se evalúa en esta versión

Para esta prueba, explícitamente **no son criterio de evaluación**:
- Idempotencia o manejo de re-ejecuciones fallidas/parciales.
- Manejo de errores estructurado, logging o tests.
- Performance tuning fino de Iceberg (compactación, bucketing, tamaño óptimo de archivos).
- Documentación formal de arquitectura.

El tipado básico, el upsert real en Silver y el manejo mínimo de nulos (sección 5) **sí son requisitos**, no están en esta lista: son precondiciones para que el patrón Data Vault tenga sentido, no prácticas de robustez operacional. La diferencia es esa — todo lo que es "necesario para que el reto mida lo que queremos medir" se pide; todo lo que es "cómo se vería esto en producción" se deja fuera.

Es un reto de "¿supo apañárselas con un concepto nuevo, sobre un volumen real?", no un examen de estándares de producción.

## 8. Entregables

1. **Código:** jobs de Glue usados (Bronze y Silver), en un repo o carpeta comprimida. No es necesario que esté pulido.
2. **Evidencia de que corrió:** capturas de consola de Glue o resultado de una consulta en Athena mostrando las tablas de Bronze y Silver con datos reales.
3. (Opcional, no obligatorio) Cualquier nota corta que quiera dejar sobre su razonamiento — no se pide un documento de diseño formal.

La explicación del diseño se hace principalmente en la conversación de revisión, no por escrito.

## 9. Criterios de evaluación

| Criterio | Peso sugerido | Qué se observa |
|---|---|---|
| Agilidad de aprendizaje | 30% | Qué tan bien entendió el concepto de Data Vault partiendo de cero, calidad de las preguntas que hizo (si hizo), y qué tan razonado es su modelo aunque no sea perfecto |
| Resultado funcional | 35% | Que las tablas Bronze y Silver existan como Iceberg, con datos correctos, tipado consistente, manejo mínimo de nulos, y que el flujo efectivamente corra de punta a punta sobre el volumen entregado (300k-800k filas) |
| Modelo Hub/Satellite/Link | 25% | Que haya identificado y construido al menos un Hub y un Satellite coherentes con la fuente, **escritos con upsert/MERGE real** (no overwrite completo); puntos extra si reconoció y resolvió con criterio la ambigüedad del Ubigeo |
| Sustentación | 10% | Capacidad de explicar y defender sus decisiones en la conversación de revisión |

## 10. Restricciones y supuestos

- Cuenta de AWS: sandbox provista por la empresa.
- Archivo fuente: subconjunto de 300k-800k registros, provisto por la empresa (no se descarga el padrón completo).
- Sin orquestador: ejecución manual desde la consola de Glue.
- Uso de documentación externa y asistentes de IA: permitido y esperado.

## 11. Tiempo sugerido

Un presupuesto de **6 a 8 horas efectivas de trabajo**, repartidas como el candidato prefiera en 2-3 días calendario. Se le puede indicar explícitamente que no se espera una solución exhaustiva y que puede detenerse ahí aunque sienta que "le faltó pulir" — eso también es parte de lo que se evalúa en la conversación (qué tan bien identifica qué le faltó y por qué).

---

## Anexo — Guía de referencia para quien evalúa (no compartir con el candidato)

- **Hub esperado como mínimo:** Hub de Contribuyente (llave de negocio: RUC).
- **Satellite(s) esperado(s):** atributos descriptivos del contribuyente (nombre/razón social, estado, condición de domicilio, domicilio fiscal). No hace falta que los separe en más de un Satellite.
- **Punto de decisión a observar (no penalizar la elección, solo si la reconoció):** tratamiento de Ubigeo como atributo simple vs. como Hub + Link de ubicación.
- **Bandera de alerta real:** que no distinga en absoluto Bronze de Silver (por ejemplo, que "Silver" sea literalmente el mismo dato sin ningún Hub/Satellite real), que Silver se escriba con overwrite completo de la tabla en cada corrida (sin upsert/MERGE, lo que anula cualquier historia de Satellite), o que no pueda explicar en la conversación qué es un Hub o un Satellite en sus propias palabras — eso sí indicaría que no hubo apropiación del concepto, más allá de que el código corra.
