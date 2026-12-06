# Montaje de noticias para Reels y TikTok · 29/11/2026

La versión 4 sustituye las dos frases y los dos planos breves por una explicación continua. VIDEO_CREATOR_ENABLED activa el nuevo formato para futuras ediciones; conserva las entregas y decisiones de revisión anteriores.

## Decisiones creativas

- Objetivo de 25–35 segundos cuando hay información suficiente. Se preparan tres a cinco planos y un guion de hasta 75 palabras, con un límite menor si hay menos planos; no se rellena una noticia escasa con afirmaciones nuevas.
- El protagonista y el cambio concreto aparecen al abrir. El desarrollo aporta el hecho, la razón atribuida y el contexto documentado. El cierre resuelve la explicación y evita peticiones artificiales de interacción.
- El texto hablado forma una sola conversación con pausas y pregunta breve, sin leer los rótulos ni pegar cinco locuciones independientes. La voz original de Qwen3-TTS Voice Design recibe instrucciones de español latinoamericano, tono cercano, variación de entonación y ritmo moderado. No utiliza una voz de referencia ni imita a una persona identificable.
- Los planos documentales incluyen contexto de la noticia, acciones físicas concretas, luz práctica y distintos encuadres. Las referencias nuevas son verticales, 576 × 1024, y el prompt exige una fotografía completa, sin titulares incrustados, tarjetas o infografías. Un encuadre corregido por el operador puede retirar un encabezado del material original, sin cambiar el texto aprobado.
- El vídeo ocupa la pantalla. El titular de apertura dura poco, los rótulos aparecen al cambiar de idea y los subtítulos destacan la palabra pronunciada. Las agrupaciones evitan dejar artículos y preposiciones al final de una frase.
- Los cortes se reparten entre ritmo narrativo y cobertura real del material. No se obliga a un plano de cuatro segundos a cubrir siete segundos de voz. Se valida una velocidad de reproducción cercana a la original; se rechaza material insuficiente en vez de congelarlo, repetirlo o invertirlo. Los insertos reencuadran vídeo que sigue moviéndose.
- La mezcla conserva la voz completa, normaliza sus picos y añade una capa tonal original muy discreta, sin canciones descargadas ni sonidos que pretendan documentar el incidente.

## Coste y fiabilidad

La voz se prepara antes de gastar GPU en los clips, para priorizar su calidad y validar el relato antes del montaje. La voz usa la API pública oficial Qwen/Qwen3-TTS de ZeroGPU con la cuenta gratuita ya conectada. Comparte su cuota con las imágenes y los clips. La conexión TLS mantiene afinidad de réplica durante solicitud, consulta y descarga. El identificador de generación se guarda antes de esperar; una consulta interrumpida reanuda esa petición sin reservar otra locución. Un fallo confirmado de cuota permite utilizar Aura 2 en español, voz Estrella. Una confirmación perdida de ese respaldo tampoco se convierte en un bucle de nuevas locuciones. Ninguna de estas rutas activa Inference Providers ni una suscripción.

Guion, audio, marcas de palabras, clips y montaje se guardan por separado. Un guion rechazado conserva el defecto concreto y el borrador como datos para una corrección acotada; nunca pasa a locución sin validarse. Se comprueban por separado las citas seleccionadas, aunque no sean contiguas, y se evita traducir billion como billones. Los controles conservan las cuotas diarias de voz y texto. Se admiten WAV y MP3 con tamaño acotado; los archivos de voz se descargan únicamente desde el host autorizado. El operador puede importar una locución ya generada en una edición privada pendiente de revisión, sin volver a gastar GPU. Los medios de una entrega confirmada se liberan después de conservar su identificador de Telegram.

La cuota gratuita no es capacidad ilimitada. La muestra reutiliza cuatro clips distintos de la misma noticia y un nuevo plano, junto a una nueva voz de unos 25 segundos. La revisión quitó un encabezado que el generador había dibujado dentro del plano nuevo. Los próximos prompts separan explícitamente conocimiento de la noticia y composición de la fotografía.

La exportación es H.264/AAC, 1080 × 1920 y 30 fps. Wan genera aquí a 16 fps; no se afirma que la toma sea nativa de 1080p/30 ni una grabación real. La indicación de voz y escenas con IA permanece visible. La revisión humana y la publicación siguen separadas.

## Qué se puede inferir del algoritmo

TikTok describe el tiempo viendo, terminar o saltar un vídeo y las interacciones como señales. Su guía creativa recomienda estructura de apertura, desarrollo y cierre, vídeo vertical, sonido y espacio para la interfaz; esa guía es publicitaria, no una fórmula del ranking orgánico. Meta ofrece métricas de tiempo total y medio de visualización de Reels. Estas fuentes justifican probar claridad inicial, desarrollo útil y ritmo visual. No publican una puntuación secreta que garantice alcance.

La mejora debe evaluarse con datos reales: retención inicial, tiempo medio relativo a duración, finalización y compartidos por alcance. No se fabrica una puntuación de viralidad. Todavía no hay datos de rendimiento de esta nueva edición; el cambio se valida como producto y montaje, no como resultado viral demostrado.

Fuentes primarias:

- [Recomendaciones de TikTok](https://newsroom.tiktok.com/how-tik-tok-recommends-video-for-you).
- [Creative Codes: guía de creatividad para anuncios](https://ads.tiktok.com/business/en/creative-codes).
- [Métricas de visualización de Instagram Reels](https://about.fb.com/news/2023/04/instagram-reels-trending-audio-and-gifts-updates/).
- [Qwen3-TTS Voice Design, español y control expresivo; licencia Apache 2.0](https://huggingface.co/Qwen/Qwen3-TTS-12Hz-1.7B-VoiceDesign).
- [Implementación oficial del servicio gratuito](https://huggingface.co/spaces/Qwen/Qwen3-TTS/blob/main/app.py).
- [Cuotas compartidas de ZeroGPU](https://huggingface.co/docs/hub/en/spaces-zerogpu).
- [Aura 2 en español](https://developers.cloudflare.com/workers-ai/models/aura-2-es/).


## Revisión 5 · 03/12/2026

La edición news-motion-v5 conserva las versiones entregadas y cambia la planificación: primero se valida el guion con sus citas congeladas y después se elige un plano distinto para cada idea hablada. Una frase breve no hereda todas las entidades del artículo. La cobertura se ajusta a tres, cuatro o cinco ideas útiles; no se repiten dos imágenes para simular cinco escenas. Los prompts de generación describen una acción física y evitan monedas flotantes, transformaciones de objetos y textos dibujados dentro de la fotografía.

La presentación full-frame-news-v2 utiliza vídeo a pantalla completa, subtítulos dentro de la zona segura y un titular inicial breve. Los cortes siguen los cambios de idea detectados en el audio, con una velocidad cercana a la toma original. Se recorta el material sobrante; no se fuerza al plano corto a cubrir una frase larga. El cierre completa el último dato y no añade una pregunta genérica. La voz se mezcla limpia, sin la antigua capa tonal. Una edición opcional solo retira silencios medidos entre palabras alineadas, conserva el audio hablado y actualiza las marcas de subtítulos.

### Metraje real y fallos de fuentes

Se incorpora una ruta de metraje con licencia gratuita, sin modelos instalados en el PC. El catálogo inicial tiene siete fuentes revisadas de mercados, redes, servidores y hardware, incluido un archivo histórico de IBM. Las elecciones rotan de forma estable por URL de noticia y no repiten la misma fuente dentro del vídeo. Se trata de material ilustrativo: no se presenta a un operador anónimo como la persona citada, ni un plano de hardware clásico como un ordenador cuántico. Los planos incorporan autor y procedencia; el archivo histórico requiere además fecha, enlace y CC BY 3.0.

Cloudflare extrae solo el fragmento necesario. Las lecturas de red tienen un máximo total de 32 MB y comprueban el tamaño recibido incluso si la CDN omite Content-Length. Se admite una respuesta completa acotada si la fuente no sirve rangos. El máster no se almacena en la base de datos. El extracto se codifica sin audio original y se reutiliza en el montaje.

La prueba real encontró un 429 de Wikimedia desde Cloudflare, aunque el mismo archivo era accesible durante la revisión local. El flujo identifica ese fallo, suspende esa fuente durante 24 horas y utiliza otro plano autorizado de hardware, señalado como ilustración. Un fallo transitorio permite un reintento; después cambia de fuente o genera únicamente el plano que falta mediante la cascada de IA. Los planos terminados, la narración y los contadores se conservan. El diagnóstico de recursos es privado y solo admite claves del catálogo, sin URLs arbitrarias.

La cobertura del catálogo es inicial y temática; las noticias de otros asuntos siguen usando la generación de escenas. Esta ruta no consume GPU para los planos cubiertos, pero la redacción, voz, alineación y navegador conservan sus propios límites. DAILY_VIDEO_LIMIT pasa de uno a dos dentro del intervalo ya admitido y no se reinicia ningún contador. No se activan servicios de pago.

Referencias de los recursos: [licencia Pexels](https://www.pexels.com/license/), [archivo IBM Research](https://commons.wikimedia.org/wiki/File:The_World%E2%80%99s_First_Integrated_Quantum_Computing_System.webm), [fuente original con licencia Creative Commons](https://www.youtube.com/watch?v=LAA0-vjTaNY). Las páginas concretas de autor, descarga y licencia quedan en assets/resource-footage.js.

### Comprobación de la muestra desplegada

La edición de prueba se terminó en Cloudflare y llegó al bot para revisión (mensaje 3111). El primer intento de exportación devolvió un 503; la cola conservó los cinco planos y completó automáticamente el segundo intento. El MP4 final dura 22,976 segundos, mide 1080 × 1920 a 30 fps, usa H.264/AAC y ocupa 5.326.007 bytes. Se revisaron cinco fotogramas repartidos por el vídeo y se verificó audio no silencioso desde 0,136 segundos. No se afirma una evaluación auditiva humana ni viralidad demostrada.

El guion revisado tiene 62 palabras y cuenta la fuente actualizada al 11%; la publicación de X previamente aprobada al 10% se conserva. Esta muestra usa la voz de respaldo kokoro-alex-es, no Qwen. La edición de silencios está disponible, pero no retiró audio en este caso. Los cinco planos son metraje con licencia gratuita, sin monedas generativas deformadas; el recurso cuántico no disponible se sustituyó por hardware informático identificado expresamente como ilustración. Las 442 pruebas pasaron y el acceso al diagnóstico de recursos sin autorización devolvió 401.


## Revisión 6 · 03/12/2026 · Portada y explicación visual

news-motion-v6 y editorial-story-reel-v1 cambian las nuevas creaciones. Los trabajos anteriores conservan su versión y su renderer. El perfil de referencia [Trading Empire](https://www.tiktok.com/@tradingempire.es) se revisó visualmente, incluyendo [Bitcoin](https://www.tiktok.com/@tradingempire.es/video/7714067611063045415) y [XRP](https://www.tiktok.com/@tradingempire.es/video/7714450405110910241). Se observaron portadas con un sujeto grande, un titular inferior muy legible, fondos oscuros y escenas de explicación con tarjetas y subtítulos arriba. El archivo de referencia no pudo descargarse: no se afirma haber evaluado ni reproducido su voz. No se reutiliza el material de esa cuenta.

La portada propia identifica un sujeto real del catálogo, el hecho y un resumen documentado. Usa Montserrat con licencia OFL, blanco y un acento según el tema. Se renderiza al comienzo del MP4 con la narración entrando inmediatamente, y se produce un JPEG completo y una miniatura de 180 × 320. Ambos se guardan junto al plan y acompañan al envío de Telegram; los antiguos vídeos sin portada conservan su entrega. [Parámetros oficiales de Telegram](https://core.telegram.org/bots/api#sendvideo). La portada completa también queda incorporada al vídeo para seleccionarla al publicar en TikTok; no se ha automatizado esa publicación.

Cada idea alterna un fragmento de metraje y una ilustración en movimiento: sujeto identificado, red, computación o infraestructura según su contexto. Las tarjetas llevan el rótulo «Resumen de la noticia», sin simular capturas de otra cuenta. Los subtítulos se colocan arriba y los rótulos principales abajo dentro de la composición. El vídeo de recurso se reproduce una vez, a velocidad real; no se congela ni se repite para alargar una frase. Los segundos restantes se dibujan como animación. Se mantienen los créditos de archivo, licencias y el aviso de voz sintética/material ilustrativo.

Los nuevos guiones permiten hasta 110 palabras en 3–5 ideas y un máximo de 52 segundos. Se solicita una explicación más desarrollada cuando la fuente la permite, manteniendo evidencias, cifras, condicionales y negaciones. Un extracto corto no se alarga con hechos inventados. La voz expresiva primaria y sus respaldos gratuitos no se cambian por una imitación del creador de referencia. Los límites de solicitudes y los contadores diarios continúan vigentes.

Para admitir narraciones de esa duración, el máximo de descarga PCM es 2,8 MB y el de respuesta MP3 es 1 MB; las marcas de palabras se comprueban hasta 55 segundos. La caché no aumenta: admite como máximo dos audios de 1,8 MB, y los más grandes permanecen solo en el trabajo hasta la limpieza de entrega. No se activa un servicio de pago.

La muestra de montaje reutiliza la narración ya creada para la noticia de Bitcoin y cinco clips con licencia. Dura 23.275 segundos, mide 1080 × 1920 a 30 fps, usa H.264/AAC y ocupa 3718539 bytes. Incluye aproximadamente 10.1 segundos de metraje y 13.2 de ilustración animada. La duración de esta muestra corresponde al audio reutilizado; no representa la duración objetivo de cada vídeo nuevo. Se comprobaron cinco fotogramas, el primer sonido a 0.186 segundos, niveles no silenciosos y el tamaño de miniatura. 466 pruebas completas y 34 comprobaciones específicas superadas. No se afirma un aumento medido de viralidad.


## Revisión 0.36.0

Las nuevas ediciones v7 alternan tres composiciones: resumen con sujeto o metraje, cifra/fecha literal con contexto y relación entre sujetos originales. El nombre, importe o fecha procede del guion validado; no se fabrican cotizaciones. Las ediciones anteriores conservan compatibilidad. La muestra mantiene el audio anterior para comparar solo el montaje y ocupa 3.656.869 bytes a 1080 × 1920/30 fps. Se revisó un vídeo adicional de sectores cripto y otra portada del perfil solicitado; no se escuchó ni se imita la voz del creador. Véase [lista de correcciones y límites](spanish-and-visual-quality.md).

## Revisión 0.37.0

La edición v8 cambia las composiciones con el contenido y amplía el espacio para una explicación hablada. La producción moderna deja de estar limitada por dos vídeos diarios del bot; conserva los límites reales de los proveedores, el control por etapa y las solicitudes inciertas. Los clips licenciados preparados se reutilizan entre trabajos. Véase [diagnóstico, tareas realizadas y límites restantes](video-production-2026-12-04.md).

## Revisión 0.40.0 · Ritmo de voz más ágil

Se conserva Néstor, la voz española que el usuario prefirió, y se añade el perfil `news-upbeat-v1`: ritmo un 7% más ágil mediante compresión temporal que preserva el tono, una pequeña mejora de presencia y control suave de picos. No se envían parámetros de emoción o velocidad que el proveedor no admita ni se genera otra voz para aplicar este tratamiento. Los audios originales y su caché se conservan.

Las marcas de palabras, subtítulos, cambios de escena y duración se ajustan conjuntamente. Las nuevas creaciones guardan el perfil en el plan. Los trabajos pendientes que aún no tienen MP4 enviado o aprobado reciben el ajuste antes de exportar; las ediciones ya entregadas conservan su archivo.

La muestra con el mismo guion de Tesla/SpaceX dura 31,744 segundos a 1080 × 1920 y 30 fps. Mantiene voz, cinco planos y contenido; se comprobaron audio no saturado, primer sonido a 0,181 segundos y cinco fotogramas repartidos por el vídeo. La prueba de tono mantiene una señal de 220 Hz dentro de un margen de 2 Hz después del cambio de ritmo. Las 510 pruebas completas verifican también la compatibilidad con ediciones anteriores y la actualización de trabajos pendientes sin volver a sintetizar su voz.
