# Vídeos de noticias · 28/11/2026

Actualización 29/11: [la versión 4](creator-reels.md) añade una voz expresiva, guiones más desarrollados, cinco planos y montaje a pantalla completa. El resto documenta el formato anterior y la infraestructura compartida.

El botón «Crear vídeo de esta noticia» utiliza generación de vídeo Wan 2.2 I2V A14B y Lightning LoRA mediante su API pública de ZeroGPU. Produce dos o tres planos de cuatro segundos con movimiento de personas y objetos. El titular original, el extracto y el detalle concreto del plano forman parte del prompt. Las imágenes propias de cada noticia son referencias visuales; el resultado son fotogramas generados, no un desplazamiento sobre una foto.

La salida es un MP4 H.264 de 1080 × 1920 y 30 fps, con logo, textos breves, atribución e indicación visible de ilustración con IA. El servicio genera a 16 fps; la exportación adapta esos fotogramas a 30 fps, sin afirmar interpolación ni detalle nativo de 1080p. Las referencias cuadradas preservan su composición con un fondo del mismo vídeo en movimiento.

La versión 3 incorpora narración continua con Aura 2 en español, voz Aquila, mediante VIDEO_NARRATION_ENABLED=true. Un microguion conecta el protagonista, el hecho principal y su contexto. Cada frase aporta una evidencia literal de su plano; se comprueban número de palabras, cifras, atribuciones y negaciones. No se utiliza la opinión editorial como fuente. Se comprueba el desfase entre marcas de tiempo y actividad de la voz y se calibra cuando es necesario, conservando un pequeño margen antes de la primera palabra. Los subtítulos muestran el texto validado y usan los tiempos de palabras reconocidos por Nova 3; una discrepancia importante bloquea el montaje para revisar el audio guardado. La voz se genera una sola vez para evitar entonación de frases pegadas. No se alteran entregas antiguas sin voz.

Los planos ocupan más pantalla, los rótulos se acortan y los subtítulos destacan la palabra pronunciada. Cada corte sigue el inicio de la siguiente frase. Se adapta la velocidad de reproducción dentro de límites, sin congelar ni repetir planos; una voz demasiado larga o rápida requiere revisión. La exportación añade AAC a 48 kHz, margen al principio y final y normalización de picos. Las escenas siguen siendo vídeo generado, sin sustituirlas por fotografías.

El propietario puede añadir música desde TikTok, Reels o Shorts. No se descarga música protegida ni se fabrican testimonios, grabaciones de hechos reales o documentos confidenciales. El montaje anterior de fotos con voz y zoom está retirado del botón y de la cola predeterminada; su código conserva archivos y revisiones históricas y requiere VIDEO_SLIDESHOW_ENABLED=true para ejecutarse. VIDEO_ENABLED controla la nueva función y DAILY_VIDEO_LIMIT se fija en un vídeo nuevo diario.

Guion, voz y alineación se guardan por separado. Un reintento del montaje reutiliza el audio; una llamada de voz sin confirmación no se repite ese día. Los límites adicionales son seis peticiones de guion, cuatro de voz, 1.200 caracteres hablados y cuatro alineaciones diarios, siempre dentro de la cuota compartida gratuita de Workers AI. Los errores conocidos de validación del texto pueden corregirse dentro de ese límite. No hay proveedor de pago activado. Una revisión narrada puede reutilizar los clips originales mediante los endpoints privados /admin/video/<id>/narrated y PUT /admin/video/<nuevo>/clip/<posición>; crea otra edición sin aprobar, sin consumir GPU adicional. Las lecturas de guion, tiempos y voz también exigen autenticación.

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
- [Voz española Aura 2 en Workers AI](https://developers.cloudflare.com/workers-ai/models/aura-2-es/).
- [Características de las voces](https://developers.deepgram.com/docs/tts-models).
- [Alineación con Nova 3](https://developers.cloudflare.com/workers-ai/models/nova-3/).
