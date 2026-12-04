# Español, identidad visual y montaje — 0.36.0

## Tareas y correcciones

1. Traducción: sustituir el tope interno de 24 intentos y la salida pública en inglés por una cascada con Cloudflare y MyMemory, caché persistente por texto y exclusión mutua. Separar consumo interno de saldo real del proveedor. Los fallos tienen espera y reintento; una respuesta inválida nunca se convierte en texto preparado.
2. Exactitud: comprobar cifras, negación, condicionales, propuestas futuras, personas, empresas y países. Los nombres desconocidos también se conservan; Warsh no puede convertirse en Washington. Los nombres comunes de tecnologías admiten traducciones naturales, sin exigir que coincidan las etiquetas internas del selector visual.
3. Recuperación: traducir tarjetas antiguas en el mismo mensaje, sin duplicarlas. Los borradores de X no aprobados se corrigen como revisiones archivadas; los archivos aprobados o con entrega ambigua se conservan. Los vídeos que esperan traducción guardan su noticia de origen y un reintento automático.
4. Imágenes: componer Amazon y Blue Origin con originales identificados. Una empresa sin logotipo verificado recibe contexto físico sin marcas; el generador no debe redibujar su nombre. Las restricciones del generador preceden al contexto y no se cortan al limitar el texto.
5. Seguridad cuántica: usar un recurso documental específico de IBM Q, identificado como archivo de 2019 y con autor, enlace y licencia. No representa un ataque exitoso ni una solución de Bitcoin ya terminada. Los contextos de este tipo no se sustituyen por rostros o robots ajenos a la noticia.
6. Vídeos: `news-motion-v7` alterna resumen, cifra o fecha literal del guion validado y relación entre sujetos originales. Conserva metraje en movimiento, subtítulos sincronizados, portada y créditos. Las versiones anteriores siguen admitidas y no se modifican las entregas aprobadas.

## Límites y operación

Cloudflare permite hasta 120 intentos internos de traducción al día; el modelo sigue compartiendo el cupo gratuito de neuronas con otras tareas. Una respuesta editorial inválida prueba el modelo dedicado [M2M100](https://developers.cloudflare.com/workers-ai/models/m2m100-1.2b/), dentro de ese mismo contador y del mismo cupo: no se presenta como un proveedor independiente. El saldo restante no se da por medido. MyMemory tiene un límite gratuito anónimo documentado de 5.000 caracteres diarios; el bot reserva como máximo 4.500 y nunca proporciona un correo inventado. Cada solicitud de ese servicio queda por debajo de 500 bytes. Se cuentan también intentos fallidos. Los proveedores no comparten circuitos: un fallo de transporte no se anuncia como cuota agotada. [Especificación oficial](https://mymemory.translated.net/doc/spec.php), [límites oficiales](https://mymemory.translated.net/doc/usagelimits.php).

La caché evita traducir de nuevo el mismo titular. Las traducciones rechazadas se reevalúan después de cinco minutos. El agotamiento explícito de un proveedor abre su circuito hasta el siguiente día UTC. Ninguna integración activa facturación o cambia a una API de pago. Si todos los servicios fallan, se conserva la solicitud y el resto de noticias válidas puede continuar.

`/admin/operations-status` muestra proveedores, reservas, último resultado, circuitos y cantidad de titulares originales pendientes. La recuperación de mensajes existentes usa la acción privada ya disponible de actualización de controles: `?translate=true` procesa como máximo cuatro tarjetas por llamada; `&id=…` permite revisar una tarjeta concreta. La corrección editorial opcional `headline` exige una noticia concreta, valida nombres y cifras y respeta las ediciones aprobadas. Se conserva en la memoria de traducciones para reutilizarla sin gastar solicitudes. No aprueba imágenes ni publicaciones. No permite SQL arbitrario ni descargar archivos de otros usuarios.

En la comprobación en vivo se corrigieron las tarjetas de las capturas en sus mensajes existentes. Algunas recibieron una revisión editorial autorizada de la traducción, especialmente Jensen Huang y el titular sobre IA y ciberataques, cuyos resultados automáticos no superaban la comprobación. No se presenta ese caso como éxito del respaldo: MyMemory respondió a la prueba real externa, pero registró una espera de transporte desde el trabajador de producción. El circuito distingue esa indisponibilidad de una cuota agotada y mantiene los reintentos. Los contadores no se reiniciaron para forzar el resultado.

## Referencias visuales

Se revisó de nuevo el [perfil solicitado](https://www.tiktok.com/@tradingempire.es), el vídeo de sectores cripto `7714784980475464999` (68,5 s, por segmentos) y la portada del vídeo sobre Solana y Bankman-Fried `7713306441712438561`. Complementan las observaciones anteriores de Bitcoin y XRP/SWIFT. Se observaron jerarquía tipográfica, cifras grandes, conexiones de entidades, tarjetas y cambios de composición. No se afirma una comparación auditiva ni una mejora de retención medida: la cuenta de referencia no aporta las métricas privadas del bot.

La muestra de montaje v7 reutiliza audio y clips ya disponibles para comparar el diseño sin otra generación de voz. Dura 23,275 s; 1080 × 1920, 30 fps, H.264/AAC, 3.656.869 bytes. Los nuevos guiones pueden durar hasta 52 segundos cuando los hechos lo permiten. No se ralentizan ni repiten clips para alargar la narración.

## Procedencia del recurso científico

`public/news-scenes/ibm-quantum-archive.jpg`: fotograma recortado del fragmento de IBM ya verificado para los vídeos. Autor: IBM Research. Archivo de 2019. Original: [The World’s First Integrated Quantum Computing System](https://commons.wikimedia.org/wiki/File:The_World%E2%80%99s_First_Integrated_Quantum_Computing_System.webm). Licencia [CC BY 3.0](https://creativecommons.org/licenses/by/3.0/). Modificaciones: extracción de fotograma, eliminación de bandas laterales y ajuste de tamaño. El crédito acompaña a la imagen renderizada.

Amazon: [centro de prensa original](https://press.aboutamazon.com/logos). Blue Origin: [original de la empresa conservado en Commons](https://commons.wikimedia.org/wiki/File:Blue_Origin_new_logo.svg). Estos originales se usan para identificar sujetos de noticias; no se atribuyen al modelo de imágenes.
