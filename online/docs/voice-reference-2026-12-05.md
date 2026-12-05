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
