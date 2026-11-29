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
