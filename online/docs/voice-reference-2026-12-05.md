# Voz de referencia y ritmo del reel · 05/12/2026

## Qué se pudo analizar

Referencia aportada: [TermoDiario, vídeo 7715626349016141089](https://www.tiktok.com/@termodiario/video/7715626349016141089), obtenido desde el enlace corto del usuario. Se recuperaron el audio público de 108,617 s, 45 segmentos de subtítulos ASR y la portada. El MP4 público devolvió 403; no se intentó eludir esa respuesta mediante un proxy. No afirmar que se visualizó el montaje completo. El análisis de voz es acústico y de transcripción; este entorno no permitió una evaluación auditiva perceptual. No se conoce con certeza la voz comercial original ni la herramienta que la generó.

Los subtítulos contienen 337 tokens en 104,92 s: aproximadamente 193 por minuto. Son una aproximación, pues ASR divide o agrupa cifras y contiene errores. Los espacios entre segmentos tienen una mediana de 0,20 s y un percentil 90 de 0,36 s; tampoco equivalen a silencios medidos palabra por palabra. No interpretar automáticamente todo el audio de fondo como habla.

La estimación YIN a 8 kHz, restringida a ventanas periódicas de confianza, da una mediana aproximada de 140 Hz en la referencia, 119 Hz en Jorge original, 139 Hz en Álvaro y 93 Hz en Gonzalo. Los textos y las mezclas difieren; estas cifras no identifican una voz ni prueban equivalencia perceptual. Se seleccionó Álvaro como aproximación técnica, sin clonar al creador ni modificar artificialmente el timbre. El usuario escuchó la muestra final y confirmó «Sí, se acerca; mantener esta». Esa primera aprobación se revisó después: la preferencia vigente es Jorge con el ritmo y la puntuación del guion nuevo. El vídeo anterior de Jorge ya rondaba 196 palabras/minuto; acelerarlo más no solucionaba por sí solo el estilo.

## Cambios de producción

1. Se admite una selección acotada de dos voces Edge: Jorge es-MX y Álvaro es-ES. Se registra la voz efectivamente usada, conservando los circuitos y respaldos existentes. Cambiar de voz dentro de Edge no crea una cuota independiente.
2. `news-reference-v1` busca 195 palabras/minuto después de la edición de pausas. El ajuste queda entre 0,9× y 1,25×, conserva el tono y transforma las marcas de subtítulos con la misma escala. Si no hace falta cambiar velocidad, conserva las muestras originales. Las ediciones anteriores mantienen su perfil guardado.
3. La política de guion `conversational-news-v8` pide una curva oral: dato principal, explicación conectada y cierre que completa la noticia. Alterna longitudes, conserva condiciones y atribuciones y usa puntuación gramatical para respirar. Evita puntos suspensivos artificiales, instrucciones de actuación, gritos y un punto obligatorio por cada corte de plano. No introduce datos financieros del vídeo de referencia en las noticias propias.
4. `news-visual-v2` muestra más metraje a velocidad nativa, con una entrada desde 0,35 s en vez de 0,8 s y una mayor proporción del plano asignada al clip. Respeta la duración licenciada, sin congelar, invertir ni repetir el material para simular una toma más larga. La portada exportada sigue siendo independiente de su breve exposición inicial.
5. La edición manual del guion utiliza la misma instantánea completa del artículo que la generación, únicamente si coincide la URL de origen. Se conserva la protección frente a fuentes ajenas, solicitudes de voz ya aceptadas y vídeos entregados.

La puntuación sí influye en la prosodia: Microsoft documenta pausas tras puntos y entonación de interrogaciones. Sin embargo, Edge admite un subconjunto más reducido que Azure. No se envían etiquetas de estilo o `break` no admitidas ni se promete un control emocional que el proveedor no ofrece. La mejora combina selección de voz, redacción, edición de pausas y ritmo visual; no existe garantía de viralidad.

Fuentes: [puntuación y estructura SSML de Microsoft](https://learn.microsoft.com/en-us/azure/ai-services/speech-service/speech-synthesis-markup-structure), [limitaciones del cliente Edge](https://github.com/rany2/edge-tts). Audio y archivos de la referencia conservados solo como material temporal de análisis, fuera del repositorio y de la producción pública.

## Validación

539 pruebas superadas: tono conservado al acelerar y desacelerar, sincronización de palabras, identidad del audio cuando no hay cambio de ritmo, selección de voz acotada, estado de proveedor coherente, mayor tiempo de movimiento sin extender clips y edición de guion con el artículo completo protegido por su URL. No se activa Azure ni un plan de pago.

## Cola y consumo de recursos

La verificación encontró que una sucesión de trabajos antiguos con audio pero sin clips podía posponer una edición con todos sus clips preparados. Ahora un turno de material completo alterna con la cola ordinaria: no se falsean fechas, se conservan los turnos de trabajos antiguos, se respetan los bloqueos reales de proveedor y no se interrumpe una locución con solicitud aceptada. El estado del turno se guarda bajo el mismo bloqueo serial existente.

Después del montaje se observó un 503 de recursos de Cloudflare mientras el flujo encadenaba montaje y entrega. El MP4 completo quedó en `ready`. El corredor común ahora atiende primero una entrega guardada; si no hay ninguna, avanza una etapa de montaje. El envío del MP4 recién renderizado queda para otro turno. Esto evita cargar de nuevo el archivo para subida en la misma invocación que retiene clips y salida de codificación. No se afirma una medición exacta del pico de memoria. Los límites de tamaño y los controles de envíos inciertos permanecen vigentes.

## Resultado desplegado y aprobado

Versión **0.43.2**, despliegue `5e9dee3e-f755-4d4c-a3a9-1dd94d6d8742`. El trabajo `0a6b0b4ab8b708e7197cd4a5c0759d70` reutiliza cinco clips y un guion revisado de 89 palabras, con condiciones y datos verificados de la noticia de Tesla/SpaceX. Álvaro se sintetizó desde Cloudflare; la alineación usa `edge-word-boundaries`. No se gastó otra generación de metraje ni se recurrió a Azure o una API de pago.

Telegram confirmó el mensaje **3293**, estado `review`, entrega `sent`. El archivo descargado desde Telegram coincide byte por byte con el MP4 examinado, sin nueva generación ni publicación en redes. Contenedor: **27,712 s, 1080 × 1920, 30 fps, H.264/AAC, 3.755.184 bytes**. Sonido inicial a 0,177 s, pico 0,819 y RMS 0,116; ritmo aproximado del conjunto de 193 palabras/minuto. Se inspeccionaron cuatro fotogramas del archivo final. Las ediciones anteriores de Néstor y Jorge se conservan.

La voz de la muestra se extrajo del archivo final, no de una simulación distinta. El usuario confirmó mantenerla al escucharla. Esa fue la configuración de la comparación; la elección vigente indicada abajo la sustituye. La plantilla de otros despliegues deja la activación de la referencia deshabilitada. La aprobación del timbre no identifica al proveedor del TikTok ni garantiza alcance viral.

## Preferencia vigente · Jorge con el ritmo nuevo

El usuario volvió a comparar las voces y manifestó que prefiere Jorge, conservando el tiempo de pausas y el estilo de la muestra nueva. Se restablece `EDGE_VOICE_SPEAKER=edge-jorge-es-mx` y se mantiene `VIDEO_REFERENCE_DELIVERY_ENABLED=true`: objetivo de 195 palabras/minuto ajustado a cada locución, puntuación conversacional, plano dinámico `news-visual-v2` y entrega por turnos separados. No se vuelve al montaje anterior ni a un multiplicador fijo de 1,25×. Las pausas son las que interpreta Jorge a partir del mismo guion y las que conserva la edición; no se afirma que sus duraciones coincidan exactamente con las de Álvaro.

### Verificación de la combinación con Jorge

La edición `caaa5625f05f680ba248e652373679f0` mantiene el mismo guion de 89 palabras y los cinco clips de la muestra de Álvaro, cambiando el timbre a Jorge. Telegram confirmó el mensaje **3294**, estado `review`, entrega `sent`. El archivo recibido y examinado dura **28,181 s**, mide 1080 × 1920 a 30 fps, usa H.264/AAC y ocupa **3.986.654 bytes**. Primer sonido a 0,164 s; pico 0,817 y RMS 0,102. El ritmo del conjunto ronda 190 palabras/minuto. La limitación superior de 1,25× se alcanzó en esta locución; el ajuste sigue calculándose por audio, sin alterar el tono.

La primera exportación encontró otra interrupción de recursos antes de finalizar. La recuperación conservó guion, voz y clips y terminó la segunda exportación; no se repitió la síntesis ni la generación de escenas. Para reducir los mensajes grandes entre Worker y navegador, la versión **0.43.3** transfiere tanto los clips de entrada como el MP4 de salida en segmentos de hasta 131.072 caracteres base64. El navegador conserva el archivo completo; el Worker valida tamaño, formato de segmentos y longitud final antes de guardarlo. No se amplían las rutas administrativas ni los límites de tamaño. No se afirma que esto elimine todos los límites del alojamiento gratuito.

Validación del transporte: **544 pruebas superadas** y una codificación completa de verificación con el mismo audio y material. La verificación conservó el tono, el guion y la sincronización e incluyó 20,67 s de metraje y 7,5 s de gráficos. Esta comprobación del transporte se hizo en el entorno de verificación; el MP4 de Telegram indicado arriba lo produjo el bot en la nube. El usuario dispone de `voz-jorge-ritmo-nuevo.wav`, extraído del archivo realmente recibido por Telegram.

Despliegue final verificado: **0.43.3**, identificador `3354faac-d580-4a51-97fb-41785599ea1d`. El estado remoto confirma Jorge es-MX, conexión activa, objetivo de 195 palabras/minuto, margen de ajuste 0,9×–1,25× y Azure desactivado. La preferencia vigente es Jorge con el guion y el ritmo nuevos.

## Revisión posterior: continuidad y prosodia

El usuario juzgó robótica la locución anterior y después rechazó también la prueba de Jorge con velocidad nativa +35 %, sin estiramiento posterior. Ese experimento no se activó. La prioridad vigente es **más naturalidad, con un timbre parecido a Jorge**. No considerar ninguna aprobación anterior del timbre como aprobación de la naturalidad actual.

La segunda referencia es [Bitabyte, vídeo 7715608088182672662](https://www.tiktok.com/@bitabyte/video/7715608088182672662), enviada mediante `https://vm.tiktok.com/ZGd4Avf32/`. Se recuperaron audio público, subtítulos ASR y portada. El MP4 devolvió 403; no se visualizó el montaje completo. No se identifica el proveedor, la voz exacta, un porcentaje de velocidad ni ajustes internos del creador a partir de estos datos. No se clonó esa voz.

El audio dura 148,663 s. La detección de baja energía en ventanas de 10 ms encuentra 88 intervalos internos de al menos 120 ms: mediana 270 ms, percentil 90 de 500 ms y máximo de 700 ms. Incluye posibles consonantes sordas y ruido de fondo: no es una alineación de silencios por palabra ni una escucha perceptual. Los 65 segmentos ASR tienen una separación mediana de 200 ms. Sus 507 tokens equivalen a unos 207 tokens/minuto, pero las cifras y las siglas se segmentan de forma inexacta. No usarlo como velocidad exacta de lectura.

La estimación YIN de la referencia da una mediana de aproximadamente 148 Hz y percentiles 10–90 de 99–205 Hz, frente a 120 Hz y 97–170 Hz en el Jorge del vídeo entregado. Los textos, las voces y las mezclas son diferentes; no prueba por sí sola que uno sea más humano ni identifica su identidad. Sí es compatible con la hipótesis del usuario de que la variación de entonación, junto a la continuidad de las frases, influye más que una aceleración uniforme. No añadir una oscilación aleatoria de tono para imitarla.

Se confirmó un defecto concreto de edición: siete huecos entre frases del Jorge original rondaban 862,5 ms. El presupuesto de recorte se consumía por orden cronológico: quitaba 2,4 s en los primeros seis huecos y dejaba los últimos sin tratar. El archivo publicado tenía intervalos de baja energía con mediana 440 ms y percentil 90 de 770 ms; el experimento nativo rechazado, mediana 750 ms. Por tanto, quitar el estiramiento de audio sin corregir la segmentación no resolvía el problema.

Cambios permanentes:

- `news-pauses-v2`, congelado en planes nuevos de referencia: conserva huecos de hasta 650 ms, recorta únicamente baja energía medida entre palabras y distribuye el presupuesto por todo el audio. Diferencia pregunta, frase y cláusula y conserva al menos el 45 % del intervalo quieto candidato. Tope de 4 s y 15 % de la grabación. No añade pausas por cambio de plano. Mantiene muestras habladas y transforma todas las marcas temporales junto al audio. Los planes anteriores conservan su política.
- `conversational-news-v9`: agrupa cláusulas relacionadas, evita sucesiones de frases breves con cierre repetido y pide continuidad mientras la idea no termine. Conserva los controles de hechos, cifras y atribuciones. Edge sigue interpretando la puntuación; el texto no le concede controles emocionales de Azure que no admite.
- La caché de guiones nuevos incluye la versión de redacción y conserva esa versión al validar. Ya no reutiliza un guion obsoleto como si hubiera recibido las instrucciones nuevas. Se conserva cualquier guion o audio ya aceptado y cualquier vídeo entregado. Las ediciones con solo cambio de pausas tienen identidad propia y se deduplican.

Prueba separada: Jorge es-MX, velocidad nativa +15 %, guion revisado de 87 palabras con cuatro cierres y continuidad entre dos planos, sin estiramiento ni cambio de tono posterior. Después del recorte medido dura 28,839 s (181 palabras/minuto); se quitaron 0,923 s en tres intervalos quietos, pico 0,82 y RMS 0,111. Archivo `jorge-frases-conectadas-pausas-revisadas.wav`. El usuario la escuchó y volvió a juzgarla demasiado robótica: **muestra descartada, velocidad nativa +15 % no activada**. Pidió volver al catálogo y escoger otra voz desde allí. No seguir acelerando Jorge como respuesta a ese pedido.

Como alternativa expresiva se investigó el modelo oficial Chatterbox V3 LatAm. Su demo autenticada devolvió falta de cuota compartida ZeroGPU (90 s solicitados frente a 40 s restantes); no se obtuvo audio y no se cambió a anónimo para eludirla. No se activaron modelos locales, Azure, planes de pago ni otra voz rechazada.

Verificación de las correcciones independientes de esa muestra: **549 pruebas superadas**. Montaje de comparación con cinco clips existentes: 29,184 s, 1080 × 1920, 30 fps, H.264/AAC, 4.303.812 bytes; se revisaron tres fotogramas y se verificó la decodificación del audio. Fue una comprobación en el entorno de verificación, no un nuevo envío de Telegram ni una generación de clips. La versión **0.43.4** está desplegada, `68e54d1d-e78e-4043-805d-2a3dd34b3449`, confirmada mediante `/health`. Incluye los arreglos de pausas y caché; mantiene la voz automática anterior. El catálogo de [TexVoz en español](https://texvoz.com/idiomas/espanol) quedó abierto para que el usuario compare voces. Una elección allí requiere verificar después su disponibilidad real para automatización gratuita; no presupone equivalencia con Edge ni una licencia comercial gratuita.

## Preferencia posterior: conservar Jorge y enlazar mejor la narración

Después de revisar el catálogo, el usuario decidió continuar con Jorge y pidió pausas menos marcadas y continuidad entre palabras. Solicitó además un vídeo ajeno al contexto repetido de Tesla/SpaceX. No interpreta esta decisión como aprobación de las muestras rechazadas: la naturalidad sigue pendiente de su evaluación auditiva.

La política `conversational-news-v10` reduce incisos, sujetos separados por comas y aclaraciones parentéticas. Pide conectores gramaticales entre hechos relacionados y conserva la condición de que una causa tenga evidencia. No convierte todos los puntos en comas ni genera cada palabra o plano por separado.

La identidad de síntesis `edge-jorge-flow-es-mx` sigue llamando a **es-MX-JorgeNeural**, ahora con velocidad nativa **+20 %** y ajuste de tono **+0 Hz**. Tiene una clave de caché distinta de Jorge +0 % para no devolver audio antiguo como si fuera el nuevo ajuste; conserva el mismo circuito, intervalo y cuota de Microsoft Edge. El perfil `news-native-v1` mantiene muestras y tiempos idénticos al pasar por el control de velocidad: **no aplica WSOLA ni otra aceleración posterior**. El estado de cuotas informa de la velocidad nativa y de `postStretch=false`, sin atribuirle un objetivo medido de 195 palabras/minuto.

`news-flow-v3` también trata las colas vacías de las comas y los huecos anómalos entre palabras. Solo recorta el tramo más largo de muy baja energía, con umbral RMS 0,001 y pico 0,003, dentro de marcas de palabras validadas. Mantiene guardas de 35 ms con límites nativos de Edge y 70 ms con ASR menos preciso; preserva al menos 60 ms del tramo quieto, limita cada recorte al 65 % del hueco y el conjunto a 5 s o el 18 % del audio. Referencias de hueco restante: 280 ms para pregunta, 240 ms para cierre, 140 ms para cláusula y 120 ms entre palabras. Son límites para quitar silencio, no duraciones de pausas que se añaden o fuerzan. Rampas de 3 ms solo en el centro silencioso del empalme. Las palabras, las respiraciones con energía y los huecos cortos permanecen intactos; todas las marcas de subtítulos siguen los recortes.

Las ediciones anteriores no se modifican. Una nueva edición con este Jorge puede actualizar un formato antiguo al montador editorial actual conservando fuente, planos y créditos. La identidad incluye voz, perfil y política de pausas para deduplicar solicitudes. No instala modelos locales ni activa Azure o planes de pago.

### Vídeo real de comparación: Bitcoin y seguridad criptográfica

Se utilizó la noticia aprobada de CNBC del 03/12/2026, con su instantánea histórica del descenso del 11 %. No es una cotización nueva ni se mezcló con la revisión posterior del artículo que decía 12 %. El guion revisado tiene 79 palabras, conserva la posibilidad del riesgo criptográfico y atribuye la interpretación de las ventas a James Butterfill de CoinShares. Reutiliza cinco clips licenciados, sin otra generación de metraje o imágenes.

La edición **40a5e564f9a67cbb721bf0667084f616**, desde **7c56665ae7facf165c589c95439c6ab1**, se sintetizó y montó **en Cloudflare**. Se confirmó `speaker=edge-jorge-flow-es-mx` y `timing.source=edge-word-boundaries`, sin nueva transcripción. El primer montaje completó el MP4. Telegram confirmó el mensaje **3297**, estado `review`, entrega `sent`; el archivo recuperado desde Telegram coincide byte por byte con el examinado. No se publicó en redes.

Archivo verificado: **24,619 s, 1080 × 1920, 30 fps, H.264/AAC, 3.552.645 bytes**. Ritmo aproximado del conjunto: 193 palabras/minuto; primer sonido a 0,183 s, pico 0,824 y RMS 0,107. Se inspeccionaron tres fotogramas del archivo final. `bitcoin-jorge-continuidad-voz-final.wav` se extrajo del MP4 realmente producido. Las métricas comprueban integridad y sincronización; no prueban que la voz resulte humana al oyente.

### Lectura y entrega del archivo terminado

La recuperación y un turno de entrega del MP4 preparado devolvieron 503 de recursos antes de llegar al marcador de envío. El trabajo seguía en `ready`, sin mensaje confirmado, y se conservaron los datos. El lector anterior recibía BLOBs de D1 como grandes arrays JSON de números. Ahora recupera un bloque cada vez mediante `hex(bytes)`, decodifica con `Buffer.from` y valida posición, longitud y completitud. Evita esa expansión temporal de millones de números y sirve también los archivos guardados anteriormente, sin migrarlos ni regenerarlos. Tras el despliegue, la lectura del mismo MP4 y su entrega terminaron correctamente. No se afirma que esto elimine todos los límites del alojamiento gratuito.

**555 pruebas superadas**, incluidas preservación de palabras y respiraciones, sincronización, perfil nativo sin aceleración posterior, separación de caché/estado de proveedor, edición del formato antiguo y lectura íntegra de un archivo de más de 7 MB. Despliegue final **0.43.6**, identificador **a770a496-9c39-42ce-bb28-a3e735691a01**, confirmado mediante `/health`. La voz activa sigue siendo Jorge con el ajuste descrito, pendiente de la valoración del usuario sobre esta nueva prueba.
## Decisión del usuario · 11/12/2026

El usuario aprobó la última configuración de Jorge («bien me gusta, se quedará así entre tanto»). Se conserva esa voz mientras se mejora la capacidad de producción. Las referencias posteriores a valoración pendiente son el registro histórico anterior a esta aceptación.
