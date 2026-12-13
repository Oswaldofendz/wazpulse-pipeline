# Producción, reutilización y seguimiento

Versión 0.20.5, 30 de noviembre de 2026. Conserva la política de 0 € de coste adicional y la revisión humana antes de publicar.

## Ahorrar solicitudes sin cambiar la noticia

Una revisión puede reutilizar la locución y los subtítulos medidos de otra edición únicamente cuando coinciden exactamente el texto, las frases de cada plano y la voz solicitada. La dirección de voz principal también forma parte de la identidad. Se comprueban el archivo de audio, las palabras y sus tiempos antes de reutilizarlos. Una generación asíncrona en curso se sigue consultando; la caché no abandona esa solicitud ni pone sus contadores a cero.

La caché conserva como máximo dos narraciones completas, hasta 24 horas. Si se empleó una voz de respaldo, esa entrada dura 30 minutos para permitir volver a intentar la voz principal más adelante. Un cambio de noticia, guion o voz impide la reutilización. Un fallo al guardar la copia no invalida la locución original terminada.

Antes de preparar voz e imágenes para un vídeo nuevo, se comprueba el límite diario de vídeos del bot. Así se evita gastar esos recursos cuando ya no se puede iniciar otra edición ese día. Las revisiones que importan planos ya generados conservan su tratamiento separado.

## Saber qué está esperando

El mensaje privado del vídeo distingue guion, narración, sincronización de subtítulos, referencias, escenas con movimiento y montaje. Muestra las escenas terminadas cuando se conocen y la próxima revisión cuando existe una espera. Se edita el borrador existente y no se repite una actualización idéntica. Un aviso antiguo puede actualizarse sin solicitar otra generación. Las esperas antiguas por límites diarios del bot se acortan hasta la siguiente medianoche UTC si habían quedado aplazadas más tiempo; no se acortan las esperas de proveedor ni de solicitudes inciertas. También se comprueban los contadores del día actual: si el cupo ya se renovó, se libera una espera antigua aunque su fecha guardada aún no haya llegado. Los contadores del día anterior no se borran. Los vídeos ya entregados o aprobados quedan protegidos.

Los topes locales de guiones, locuciones, transcripciones o vídeos se nombran como límites del bot. Solo se anuncia una cuota del proveedor agotada cuando hay una señal correspondiente. Los errores sin confirmación se describen como temporales o pendientes de confirmación, sin inventar un saldo. El diagnóstico protegido `GET /admin/video-status` muestra la etapa, la espera y el número de planos terminados, sin incluir audio, guiones ni claves.

`GET /admin/media-quotas` añade las entradas activas de narración, sus bytes, su próxima caducidad y las reutilizaciones realizadas ese día. Los contadores de solicitudes siguen siendo distintos del saldo real de Neurons o de ZeroGPU, que permanece desconocido si no se puede medir.

## Escenas relacionadas con el tema

Las noticias sobre seguridad marítima indican barcos mercantes, puertos e infraestructura comercial como sujetos físicos. Las referencias verticales reciben esa misma dirección y los planos de vídeo incorporan acciones concretas: desplazamiento del buque, oleaje, cabos o grúas. Se prohíben daños, explosiones, rutas e identidades de barcos inventados. Estas imágenes son ilustrativas; no se presentan como pruebas del acontecimiento.

Un informe de un ataque físico ya no se clasifica automáticamente como un informe forense informático. Las ediciones fotográficas con una selección guardada conservan sus originales y su plan: mejorar las instrucciones futuras no cambia las imágenes que el usuario ya está revisando.

Las abreviaturas como U.S. y EE. UU. no cuentan como frases adicionales al escoger la cantidad de planos. Una noticia breve de dos láminas mantiene tres planos en lugar de forzar cinco por los puntos de una abreviatura, ahorrando referencias y movimiento repetidos.

## Guiones rechazados sin gasto de voz

El generador recibe los límites de caracteres, número de planos y rótulos que se comprueban antes de narrar, con un objetivo explícito de 11 a 15 palabras por plano para encajar la longitud total. El titular y el extracto originales completos acompañan las evidencias, para conservar las relaciones entre fechas, hechos y atribuciones. Cuando un texto se rechaza, la corrección recibe las medidas de cada campo, no solo un error genérico de longitud. El formato de respuesta también expresa el número exacto de planos y el máximo de caracteres de cada campo.

Una respuesta ya recibida con JSON mal formado o una lista de planos inválida se trata como un texto rechazado que puede corregirse dentro del presupuesto de seis intentos. No se confunde con una petición de voz sin confirmar ni se aplaza automáticamente 24 horas. Las comprobaciones de hechos, atribuciones, cifras y negaciones siguen siendo obligatorias; no se recorta el guion a ciegas para hacerlo pasar.

## Espacio y comprobación

Se mantiene el freno preventivo de almacenamiento en 100 MB medidos. La caché se omite si no se puede comprobar el espacio o no queda margen suficiente, y la limpieza existente elimina sus entradas caducadas. El máximo lógico de audio activo en ella es 3,6 MB; esto no equivale al tamaño físico total de la base de datos ni a espacio recuperado garantizado.

Validación: 294 pruebas completas superadas, incluidas las comprobaciones de cola, avisos, guion y narración. Incluyen reutilización sin llamadas adicionales de voz o transcripción, rechazo de datos corruptos o distintos, caducidad, limpieza, protección de ediciones seleccionadas, dirección marítima, avisos sin generación y rechazo del diagnóstico sin autorización.

Estos controles mejoran continuidad, consumo y coherencia de las instrucciones. No se ha generado una nueva muestra audiovisual para esta versión ni se ha medido un aumento de retención o viralidad.


## Revisión de contexto, identidades y clics · 03/12/2026

La versión 0.32.0 añade complete-news-v1. Los títulos que prometen una lista o un desarrollo, como «10 cosas…» o «Here’s what made it special», requieren recuperar hechos del artículo público o del extracto de la propia fuente. Se traduce un conjunto acotado de frases, con comprobación de cifras y entidades, y se produce un resumen centrado en esos hechos. No se inventan los puntos de una lista inaccesible ni se mantiene la promesa de diez elementos en una publicación que no los incluye. La evidencia usada queda guardada y se reutiliza sin otra llamada. Si faltan hechos o traducción, la espera no se convierte en un titular incompleto y se sigue con otras noticias elegibles. La vía rápida deriva estos artículos a la recuperación de contexto; el control se aplica también antes de notificar y preparar un canal.

La pirámide event-entities-v3 reconoce a Michael Saylor y su empresa Strategy. Se conserva Strategy como nombre propio y se distingue la caída de sus acciones de una «estrategia que se derrumba». El par x-pair-v6 incorpora marcas originales de NVIDIA, Apple y Strategy y la bandera de China. Los símbolos se insertan como archivos; los encargos de fotografía de IA piden objetos sin marca. Los retratos de Saylor y Buffett se sirven desde el propio despliegue estático, sin consumir GPU ni depender de Wikimedia en cada publicación. Los créditos y licencias se conservan en public/media-credits.json y en el pie de la imagen. Saylor: Gage Skidmore, CC BY-SA 2.0; la imagen adaptada conserva esa licencia.

Los clics repetidos sobre trabajos en cola muestran el progreso guardado con un intervalo mínimo entre avisos idénticos. La preparación tiene una reserva atómica, y solo se marca un envío incierto si se llegó a iniciar la petición de Telegram. Un error anterior al envío permite una recuperación segura; una respuesta perdida después del envío conserva la protección contra duplicados. La nueva revisión de un canal conserva el archivo de la edición anterior y limpia su espera; no sustituye una edición aprobada ni una entrega incierta. El acceso de reparación es privado y se comprueba de nuevo el estado al obtener la reserva.

Fuentes de los archivos: [NVIDIA Newsroom](https://nvidianews.nvidia.com/multimedia/corporate/nvidia-logos), [Strategy](https://www.strategy.com/), [Apple](https://commons.wikimedia.org/wiki/File:Apple_logo_black.svg), [Michael Saylor](https://commons.wikimedia.org/wiki/File:Michael_Saylor_(54559554574).jpg) y [bandera de China](https://commons.wikimedia.org/wiki/File:Flag_of_the_People%27s_Republic_of_China.svg).


Validación final: 450 pruebas completas superadas. Se reconstruyeron cuatro casos reales y se confirmó la entrega de siete imágenes. Los tres pares ya figuran aprobados por el usuario; el resumen de ciberseguridad continúa disponible para su revisión. La inversión de Buffett se explica con el importe explícito de 150 mil millones de dólares del extracto de CNBC. Las dos traducciones revisadas se guardaron como evidencia de fuente; no se fabricó la lista de diez puntos. Se descargaron seis imágenes aprobadas con el mecanismo de compartir que ya existía para comprobar los logos y retratos. Una prueba adicional simula una aprobación que llega mientras se prepara una corrección y comprueba que conserva el estado aprobado y todos sus archivos. No se midió un resultado viral ni se activaron servicios de pago.


## Pie social de las imágenes · 03/12/2026

El pie principal de las imágenes nuevas muestra TikTok @wacapital, Instagram @wacapital y wastake.vercel.app, confirmados por el usuario. Se aplica a pares, portadas y carruseles, con una composición compacta para formato horizontal y dos líneas en vertical. La fuente periodística y sus datos siguen en el texto y los registros de la publicación, sin repetirse en el pie de la imagen. Se conserva el corte horario cuando el gráfico utiliza cotizaciones.

El crédito opcional de las fotos identificadas como dominio público, como el archivo de Buffett, se retira de la composición. Las fotografías con licencia que exige atribución conservan una línea pequeña con autor, modificación y enlace de licencia, por debajo de las redes. Las imágenes sintéticas mantienen su identificación cuando corresponde. No se regeneran las fotos ni se modifican las versiones aprobadas para cambiar el pie.

Referencias de la política: [archivo de Buffett identificado como dominio público](https://commons.wikimedia.org/wiki/File:Warren_Buffett_at_the_2015_SelectUSA_Investment_Summit_(cropped).jpg) y [condiciones de CC BY-SA 2.0](https://creativecommons.org/licenses/by-sa/2.0/). Validación: 453 pruebas completas, tres comprobaciones adicionales de las cuentas confirmadas y seis formatos revisados visualmente, sin recortes del pie ni pies duplicados.


## Logos y paneles de mercado · 03/12/2026

La versión 0.34.0 incorpora x-pair-v7. Los paneles identificados de Bitcoin, NVIDIA, Apple, Binance, SpaceX, Strategy, BlackRock y Solana utilizan el arte original sobre un fondo plano de marca. Bitcoin queda en naranja; NVIDIA en verde con su versión blanca; Apple, BlackRock, Strategy y SpaceX en negro con marca blanca; Binance en negro con su símbolo dorado; Solana conserva el degradado original sobre negro. Se preserva la geometría, sin encargar logos ni monedas a la IA. La composición de NVIDIA usa el archivo monocromo oficial en modo de fusión de pantalla para integrar el negro de soporte con el fondo. El pie social cambia a tinta oscura en naranja y verde. Los retratos y las banderas conservan su tratamiento.

Los movimientos de precio afirmados pueden acompañarse con un esquema rojo o verde, sin escala ni cotizaciones. Este esquema no lleva la etiqueta de IA porque se dibuja en el propio diseño. Una noticia de Saylor sobre la caída de Strategy conserva su retrato y puede mostrar la dirección de esa acción; un anuncio de seguridad cuántica de Solana no se convierte en una subida. Los sujetos o causas explícitos siguen teniendo prioridad frente a un gráfico genérico.

El mapa usa únicamente filas válidas de una instantánea: cotización y referencia positivas, porcentaje consistente, símbolo sin duplicar, hora no posterior al corte y antigüedad máxima de tres minutos en ese corte. En noticias amplias de mercado se activa con al menos tres activos. Las noticias de menos de treinta minutos pueden reutilizar los datos del monitor, sin llamadas HTTP nuevas; no se hace con noticias antiguas, pronósticos ni resúmenes de contexto parcial. El mapa declara su alcance y usa áreas iguales: no simula un mapa completo del S&P 500 ni pesos de capitalización. Colores y porcentajes expresan el cambio real, incluso si hay activos en verde durante una noticia de ventas. Se indican cierre previo o referencia de 24 horas y la hora del corte. El primer panel de un índice puede mostrar su curva medida y el segundo el mapa. Sin histórico no se inventa una curva.

La selección y la instantánea se congelan por edición. Los reintentos reutilizan el mismo corte y las imágenes aprobadas permanecen protegidas. La vista privada de propuestas permite verificar el diseño desplegado sin reemplazarlas. Los logos y esquemas no gastan cuota de generación; la representación continúa usando el presupuesto existente del navegador.

Fuentes de los nuevos archivos: [Bitcoin](https://commons.wikimedia.org/wiki/File:Bitcoin.svg), [logo monocromo NVIDIA](https://nvidianews.nvidia.com/file/nvidia-logo-vert-1cwht?action=), [BlackRock](https://www.blackrock.com/corporate), [recursos oficiales de Solana](https://solana.com/branding) y [archivo del repositorio de la Fundación Solana](https://github.com/solana-foundation/solana-com/blob/main/apps/web/public/src/img/branding/solanaLogoMark.svg).

Validación: 460 pruebas completas, ocho paneles de marca, esquemas en ambas direcciones, mapas de 6 y 24 activos y retrato de Saylor con crédito CC. No se midió un aumento de viralidad ni se activaron servicios de pago.

Activación verificada: despliegue 568c8137-40a1-414c-97ff-03586c318925. La muestra privada de NVIDIA producida en Cloudflare tiene 52565 bytes. El estado, los archivos y el plan original aprobados permanecieron idénticos antes y después de la comprobación.


## Gráfico de dirección y portadas de vídeo · 03/12/2026

La versión 0.35.0 sustituye el esquema de siete segmentos por una composición de dirección a toda imagen: recorrido irregular, varios niveles de brillo, rejilla inclinada, partículas, velas y flechas decorativas. Su geometría es arte ilustrativo y no una serie de precios; el pie lo indica una sola vez. No hay cifras o ejes inventados. El color y sentido siguen dependiendo del movimiento afirmado en la fuente. Los pares guardados y aprobados no se sustituyen. Se añade x-pair-v8 para las propuestas privadas.

Los vídeos nuevos utilizan news-motion-v6, portadas propias, titulares de mayor peso, tarjetas de fuente y gráficos en movimiento inspirados en la referencia visual solicitada. El detalle, los límites y la validación quedan en [creator-reels.md](creator-reels.md). La tipografía y su licencia OFL se distribuyen en public/fonts. No se clona la voz de otra cuenta y no se publican vídeos automáticamente.

Activación verificada: 7885eccf-f662-4306-a021-ac93599af349. La propuesta privada del gráfico rojo se generó en Cloudflare (131903 bytes), con el estado, los archivos y el plan original aprobados idénticos antes y después. Los dos archivos de tipografía/licencia se cargaron como recursos estáticos. El Worker comprimido ocupa 2737,61 KiB.


## 0.36.0 — español y pertinencia visual

El titular original en inglés queda como referencia, sin habilitar textos o imágenes en ese idioma. La traducción tiene memoria, un modelo dedicado de calidad en el mismo cupo Cloudflare, un respaldo independiente y comprobaciones de nombres, cifras y modalidad. Las tarjetas existentes se corrigen por edición y las imágenes no aprobadas por revisión archivada. Amazon/Blue Origin usan originales; el contexto cuántico usa archivo científico identificado. La disponibilidad gratuita no se presenta como ilimitada; el fallo de transporte observado de MyMemory queda diferenciado de una cuota agotada. Ver [tareas realizadas, procedencia y operación](spanish-and-visual-quality.md).
## Producción, calidad y D1 · 11/12/2026

Ver [lista de tareas, hallazgos y validación de esta revisión](production-audit-2026-12-11.md). Se conserva Jorge aprobado y se prepara Groq gratuito como vía independiente de guiones, pendiente de conexión de cuenta. La revisión corrige el contexto visual de informes financieros, hace más visible el metraje y evita lecturas completas del historial en comprobaciones de capacidad. El aviso de D1 pertenece a un ciclo anterior; no se presenta como el saldo actual.
