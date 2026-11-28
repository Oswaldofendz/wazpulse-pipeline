# Vídeos de noticias · 28/11/2026

El botón «Crear vídeo de esta noticia» utiliza generación de vídeo Wan 2.2 I2V A14B y Lightning LoRA mediante su API pública de ZeroGPU. Produce dos o tres planos de cuatro segundos con movimiento de personas y objetos. El titular original, el extracto y el detalle concreto del plano forman parte del prompt. Las imágenes propias de cada noticia son referencias visuales; el resultado son fotogramas generados, no un desplazamiento sobre una foto.

La salida es un MP4 H.264 de 1080 × 1920 y 30 fps, con logo, textos breves, atribución e indicación visible de ilustración con IA. El servicio genera a 16 fps; la exportación adapta esos fotogramas a 30 fps, sin afirmar interpolación ni detalle nativo de 1080p. Las referencias cuadradas preservan su composición con un fondo del mismo vídeo en movimiento.

No hay narración predeterminada. El propietario puede añadir música desde TikTok, Reels o Shorts. No se descarga música protegida ni se fabrican testimonios, grabaciones de hechos reales o documentos confidenciales. El montaje anterior de fotos con voz y zoom está retirado del botón y de la cola predeterminada; su código conserva archivos y revisiones históricas y requiere VIDEO_SLIDESHOW_ENABLED=true para ejecutarse. VIDEO_ENABLED controla la nueva función y DAILY_VIDEO_LIMIT se fija en un vídeo nuevo diario.

## Coste y recuperación

ZeroGPU ofrece dos minutos diarios de GPU a visitantes y cinco a cuentas gratuitas. Vídeos e imágenes comparten esa cuota, que se renueva 24 horas después del primer uso. La duración del clip no equivale al tiempo de GPU consumido. No hay capacidad ilimitada ni servicio de pago activado. El navegador de Cloudflare mantiene su asignación gratuita compartida de diez minutos diarios.

La cuenta se verifica con whoami-v2 antes de usar la clave. La política gratuita solo utiliza cuentas personales no PRO para evitar consumo adicional de pago. Guarda un hash y el resultado de esa comprobación, no nombre, correo ni información de pago. La clave tiene permisos mínimos y se guarda como secreto de Cloudflare, con copia local cifrada por Windows. No utiliza Inference Providers.

La carga, el inicio, la consulta y la descarga usan una única conexión TLS verificada con HTTP keep-alive, mediante la API de sockets de Workers. Se comprobó que las peticiones independientes cambiaban de réplica incluso incluyendo la pista de réplica en la URL. También se descartó depender de una conexión de navegador para mantener esa afinidad. El transporte directo leyó correctamente la referencia y completó un plano en producción. Cada plano registra su solicitud antes de esperar el resultado. Las consultas y descargas pueden recuperarse con hasta cuatro lecturas acotadas; nunca solicitan otra generación. Los planos terminados se reutilizan si falla uno posterior, y un plano tardío no bloquea los siguientes. Un fallo de renderizado reutiliza los clips. Una confirmación perdida de Telegram conserva el MP4; solo una entrega confirmada libera los buffers temporales.

La edición de vídeo tiene un identificador independiente. Las aprobaciones de la noticia y del vídeo permanecen separadas. Aprobar el archivo no publica en redes. Los endpoints /admin/video/<id>/enqueue, /admin/video-step, /admin/video/<id>, /admin/video/<id>/file y /admin/video/<id>/retry exigen autenticación; enqueue devuelve el identificador de la nueva edición. Las tablas se crean de forma aditiva. El operador puede preparar una edición corta con /admin/video/<id>/compact si hay exactamente dos planos completos y el vídeo aún no se ha entregado ni aprobado. Conserva el titular, la fuente y la descripción; la decisión editorial de usar esa versión se revisa antes de publicar. No inicia otra generación ni modifica entregas confirmadas.

## Criterio creativo y comprobación

El formato abre con el asunto concreto, cambia de plano al cambiar de hecho y limita el texto que compite con la imagen. Son decisiones para facilitar comprensión y retención. TikTok menciona tiempo de visualización, completar o saltar e interacciones entre sus señales; no permite garantizar viralidad ni atribuir pesos secretos al algoritmo.

La prueba real de Wan generó un plano H.264 de 4,0625 segundos, 640 × 640 y 16 fps. La revisión mostró al analista bajar el documento y mover las manos. La exportación vertical conservó 65 fotogramas distintos y añadió textos y marca sin voz. La cuota anónima permitió esta prueba; la cuenta gratuita conectada amplía el presupuesto disponible.

Fuentes primarias:

- [Wan 2.2 I2V A14B y licencia Apache 2.0](https://huggingface.co/Wan-AI/Wan2.2-I2V-A14B).
- [Implementación del servicio](https://huggingface.co/spaces/zerogpu-aoti/wan2-2-fp8da-aoti-faster/blob/main/app.py).
- [Mediciones directas del problema de réplicas y conexión persistente](https://huggingface.co/blog/Jacob123222/image-to-video-huggingface).
- [Cuotas ZeroGPU](https://huggingface.co/docs/hub/en/spaces-zerogpu).
- [Sockets TLS de Workers](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/).
- [Precios de Inference Providers](https://huggingface.co/docs/inference-providers/pricing).
- [Decodificación de fotogramas](https://mediabunny.dev/guide/media-sinks).
- [Recomendaciones de TikTok](https://support.tiktok.com/en/using-tiktok/exploring-videos/how-tiktok-recommends-content).
- [Guía para anuncios, distinta del ranking orgánico](https://ads.tiktok.com/resources/help/article/creative-best-practices).
- [Formatos de TikTok](https://developers.tiktok.com/doc/content-posting-api-media-transfer-guide).
