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
