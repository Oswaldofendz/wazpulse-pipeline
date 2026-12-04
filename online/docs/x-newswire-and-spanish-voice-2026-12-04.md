# Revisión de X, identidad visual y narración · 04/12/2026

## Diagnóstico

La edición de Tesla/SpaceX entregada el 4 de diciembre usó Qwen. Repetía que no había acuerdo y llamaba «presidente» a Robyn Denholm. El vídeo se había preparado con un extracto RSS de una sola frase aunque el artículo ofrecía más contexto. El número de vídeos diarios del bot ya no era un límite de producción en la versión anterior; esta revisión conserva esa corrección y los circuitos de cuota reales.

## Tareas realizadas

- [x] Añadir aperturas de X según el contenido: NEW, JUST IN, UPDATE, INSIGHT, ETF FLOWS, WHALE ALERT y CONTEXT. La urgencia exige actualidad; una predicción conserva su condición de análisis. Las banderas requieren un país explícito sin ambigüedad.
- [x] Quitar el pie editorial «Fuente: …» de las opciones nuevas de X, preservando atribuciones como «según …», cifras y el límite ponderado de 280 caracteres. Las ediciones ya aprobadas y sus enlaces firmados se conservan. Se mantienen los detalles de procedencia en la revisión privada.
- [x] Incorporar archivos originales de Chainlink, Ethereum, XRP, Tesla y Grayscale. XRP usa el símbolo del activo publicado por XRPL, distinto del logotipo de XRP Ledger con llaves. Los fondos y el contraste se aplican sin generar logotipos con IA.
- [x] Añadir un panel agrupado de logotipos cuando una comparación de flujos enfrenta un activo a dos o tres activos nombrados. Por ejemplo, XRP frente a Bitcoin y Ethereum. Los porcentajes no proceden de esta selección visual.
- [x] Recuperar el artículo público cuando el extracto es escaso, guardando una instantánea del contexto para el vídeo. El cuerpo del artículo tiene prioridad sobre la descripción de metadatos para evitar duplicar la apertura. Una fuente inaccesible conserva el breve válido; no se inventan detalles para alargarlo.
- [x] Cambiar la voz de las nuevas ediciones a Néstor, español de España, de Aura 2 ES. El respaldo independiente es Kokoro CPU con `ef_dora`, español. Las solicitudes externas ya aceptadas siguen consultándose por su ID; no se duplican a ciegas.
- [x] Rechazar repeticiones del hecho central y el cargo masculino incorrecto en guiones nuevos de Denholm. Los artículos completos de cinco escenas requieren una explicación de al menos 80 palabras, sin forzar ese mínimo en extractos escasos. La evidencia, atribuciones, condicionales, escalas numéricas, negaciones e idioma siguen validándose.
- [x] Permitir revisar un guion que aún no ha enviado ninguna solicitud de voz. La revisión usa el mismo bloqueo de producción y respeta las solicitudes ya aceptadas y los audios producidos.
- [x] Añadir la portada con dos empresas y una composición de participaciones que muestra los dos porcentajes literales junto a sus empresas. Se aplica a las nuevas ediciones v10; las versiones previas conservan compatibilidad.
- [x] Dar turno a trabajos que lleven cinco minutos esperando, sin saltarse las esperas reales de proveedores. Un trabajo lento de clips no puede monopolizar la prioridad e impedir la preparación de guiones posteriores.
- [x] Activar el respaldo Wan Preview tras comprobar sus parámetros públicos actuales. Atiende fallos del modelo principal; comparte la cuota ZeroGPU y no se presenta como otra cuota independiente.
- [x] Ampliar el metraje real con cuatro fuentes Pexels verificadas para Tesla, negociación y revisión de documentos. La selección de noticias de fusión usa cinco planos distintos y evita inventar un lanzamiento o usar servidores como contexto universal. La política v3 puede recuperar una edición pendiente de la política v2, conservando narración y clips terminados.
- [x] Mantener la caché en un máximo de siete clips aunque crezca el catálogo. Las solicitudes de GPU aceptadas siguen protegidas durante una recuperación.
- [x] Superar las 507 pruebas, incluida la conservación de ediciones anteriores, formatos, recuperación, controles de cuota, turnos de cola y alineación de voz.

## Recursos y límites

Néstor usa el mismo cupo de Neurons que el resto de modelos de Cloudflare; cambiar de voz dentro de Cloudflare no crea otra cuota. Kokoro CPU es un recurso independiente de Neurons y ZeroGPU, con disponibilidad pública no garantizada. Qwen permanece solo por compatibilidad con solicitudes antiguas. Los contadores son consumo observado, no una estimación inventada de saldo restante. No se habilita gasto adicional.

El metraje real se prepara con el navegador en la nube y no consume Neurons ni ZeroGPU. El navegador conserva su propio límite de servicio; esta ruta no se presenta como otra IA ilimitada. Se validaron localmente los cuatro archivos nuevos: cinco segundos y 125–150 fotogramas distintos por clip. Sus páginas y créditos figuran en `assets/resource-footage.js`. La narración revisada de Tesla/SpaceX tiene 90 palabras, voz Néstor y alineación medida hasta 34,869 segundos.

Las aperturas, mayor legibilidad y el ritmo son decisiones editoriales inspiradas en las capturas aportadas. No se afirma un aumento medido de viralidad. Se mantienen los créditos de archivos que los requieren y los avisos de material sintético.

## Comprobación de entrega · versión 0.39.0

La edición nueva de Tesla/SpaceX terminó en la nube y Telegram confirmó su recepción para revisión (mensaje 3269). El archivo entregado mide 1080 × 1920 a 30 fps, usa H.264/AAC, dura 33,941 segundos y ocupa 4.227.051 bytes. La narración es Néstor, con 90 palabras; el primer sonido aparece a 0,187 segundos. La miniatura mide 180 × 320. Se revisaron cinco fotogramas distribuidos por el archivo enviado, incluida la atribución correcta de 80% a SpaceX y 20% a Tesla.

El montaje completó sus cinco clips mediante metraje de recurso verificado, con el cupo de Neurons agotado y los modelos de vídeo generativo fallando. No se reiniciaron los contadores ni se perdió la narración. La prueba confirma esta recuperación del montaje; no implica que todos los servicios o cuotas sean ilimitados. El archivo no se publicó en redes y permanece en revisión en el bot.

Fuentes primarias: [Aura 2 ES](https://developers.cloudflare.com/workers-ai/models/aura-2-es/), [voces y acentos de Deepgram](https://developers.deepgram.com/docs/tts-models), [voces españolas de Kokoro](https://huggingface.co/hexgrad/Kokoro-82M/blob/main/VOICES.md), [símbolo de XRP](https://xrpl.org/docs/introduction/what-is-xrp), [kit de prensa de Grayscale](https://www.grayscale.com/company/press), [catálogo Simple Icons](https://github.com/simple-icons/simple-icons).
