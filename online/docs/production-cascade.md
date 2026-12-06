# Cascada de producción: 30 de noviembre de 2026

La corrección elimina una salida anticipada: un fallo de Cloudflare abre ahora
los respaldos en la misma invocación. El pase inicial paralelo de referencias
sigue usando solo Cloudflare; las siguientes ejecuciones conservan el material
terminado y completan únicamente las referencias que faltan.

## Recursos y estado comprobado

| Recurso | Uso | Cuota independiente | Estado |
| --- | --- | --- | --- |
| Cloudflare Workers AI | Imágenes, texto, voz, transcripción | Neurons compartidos entre sus modelos | Activo; generación real comprobada en la versión anterior |
| Hugging Face ZeroGPU | Z-Image, Flux, Qwen voz, Wan vídeo | Una misma cuota GPU de cuenta para todos | Activo; cinco clips de la edición actual terminados |
| Kokoro CPU público | Voz en español | CPU ajena a ZeroGPU | Activo; WAV real validado anteriormente |
| AI Horde | Imágenes elegibles | Trabajadores voluntarios | Restricciones de temática; no puede cubrir noticias cripto |
| Pollinations Classic | Imágenes | Servicio anónimo independiente | Adaptador activado; las pruebas reales devolvieron 503, sin generación válida. No se cuenta como respaldo disponible mientras siga saturado |
| ModelScope Community API | Imágenes y vídeo | Magicubes, independientes de Cloudflare y HF | Implementado y probado con respuestas controladas; desactivado, sin cuenta conectada ni generación real validada |

Los adaptadores de Together, Stability y la API de pago de Pollinations continúan
bloqueados por la política de coste cero. Wan Preview sigue desactivado: cambiar
de demo de ZeroGPU no proporciona una nueva cuota. Un generador CPU público
produjo una imagen durante la investigación, pero no superó la revisión visual
de pertinencia; no se ha incorporado a producción.

## Pollinations Classic

Se usa exclusivamente `https://image.pollinations.ai`, sin clave, pagos x402,
redirecciones ni retirada de su marca. La exclusión mutua es global, con al menos
45 segundos entre solicitudes, presupuesto diario y tres intentos por imagen.
Una respuesta JPEG con HTTP 503 es una tarjeta de error del propio servicio y se
rechaza antes de examinar el formato de imagen. Los reintentos usan la espera
informada por el proveedor; una saturación temporal no se convierte en una cuota
agotada hasta medianoche. Un éxito solo se registra tras guardar la imagen.

Documentación del servicio Classic:
[API oficial, rama master](https://github.com/pollinations/pollinations/blob/master/APIDOCS.md).
Es distinta de la API de pago de la rama main.

## Conexión de ModelScope pendiente

La API oficial admite imágenes asíncronas y vídeo asíncrono. Es necesario crear
o conectar una cuenta, vincular Alibaba Cloud y completar su verificación de
identidad. El titular debe realizar ese trámite. No se contrata hardware ni se
configuran proveedores comerciales o recargas. La cuota actual se expresa en
Magicubes; la cifra histórica de 2.000 llamadas no demuestra el saldo actual.
El servicio ofrece capacidad gratuita para experimentación, sin garantía de SLA.

Antes de activar hay que comprobar en la cuenta el saldo gratuito, el coste en
Magicubes de los modelos concretos y una generación real de cada modalidad.
Solo entonces se guardará `MODELSCOPE_TOKEN` como secreto protegido y se
activarán `MODELSCOPE_ENABLED` y `MODELSCOPE_FREE_VERIFIED`, con modelos
explícitos y límites `DAILY_MODELSCOPE_IMAGE_LIMIT` (6) y
`DAILY_MODELSCOPE_CLIP_LIMIT` (5). La configuración entregada los deja apagados.

El código conserva cada `task_id`, consulta el mismo trabajo tras interrupciones
y guarda el archivo antes de marcar éxito. No reenvía una solicitud cuyo número
de tarea se perdió. Los archivos se descargan únicamente de dominios del
proveedor, sin transmitirles la clave. Cuando HF informa de cuota GPU agotada,
el vídeo puede pasar a ModelScope si esa conexión ya está activada. Conserva
escenas, narración, referencia de noticia, montaje y aprobación humana.

Fuentes primarias, consultadas en el navegador el 30/11/2026:
[API y requisitos](https://modelscope.ai/docs/model-service/API-Inference/intro),
[límites vigentes](https://modelscope.ai/docs/model-service/API-Inference/limits).
La documentación actual de HF también distingue sus planes:
[Inference Providers](https://huggingface.co/docs/inference-providers/pricing),
[creación de Spaces](https://huggingface.co/docs/hub/spaces-overview).
No se presupone que una cuenta gratuita permita desplegar un Docker CPU nuevo.

## Recuperación de la entrega del vídeo

Si Telegram no confirma un MP4 ya terminado, se conserva la entrega incierta y
no se envía otro MP4 automáticamente. Se intenta una sola notificación con un
enlace de lectura al archivo guardado. La página permite reproducir y descargar
el vídeo; no aprueba ni publica. La autorización caduca a los siete días y viaja
en el fragmento del enlace, fuera de las URL de solicitudes y registros normales.
La clave de administración nunca forma parte del enlace.

Una pulsación explícita posterior en la tarjeta permite volver a obtener acceso,
con el límite existente de avisos de estado. El diagnóstico y la recuperación
administrativa permanecen protegidos. La edición examinada tenía cinco clips
completos y entrega incierta; su recuperación no requiere volver a consumir GPU.

## Validación

328 pruebas pasan: salto inmediato entre proveedores, exclusión mutua, límites,
rechazo de imágenes de error, persistencia de tareas, conservación de archivos,
cuotas GPU compartidas, selección del backend independiente y enlaces privados.
Los mocks validan el protocolo y sus fallos; no acreditan disponibilidad real de
ModelScope. La activación de esa cuenta y sus pruebas reales siguen pendientes.
