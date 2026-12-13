# Carruseles informativos: 28 de noviembre de 2026

Las nuevas ediciones de noticias usan news-carousel-v4: una imagen generada para cada lámina, con una dirección fotográfica común y escenas distintas. Ya no se rellenan los cuadros con iconos, dibujos de biblioteca, mapas genéricos ni calendarios. Los gráficos construidos con cotizaciones verificadas siguen siendo gráficos con datos.

Cada petición incluye el titular original, el extracto, el protagonista principal y el título, detalle y evidencia de la lámina. El contexto se acota al máximo de 2.048 caracteres del modelo conservando JSON válido. Un informe sobre un ataque anterior no se presenta como un hackeo nuevo. Bybit es el protagonista del informe de Bybit aunque Binance aparezca como referencia secundaria. Los aranceles se ilustran con comercio y logística; una caída del Nasdaq con contexto bursátil, sin robots decorativos.

Se guardan las imágenes por noticia, plan y posición antes de renderizar. TikTok e Instagram pueden reutilizar las mismas escenas con sus dimensiones respectivas. No se renderiza el carrusel hasta disponer de todas sus imágenes. Un fallo conserva las imágenes válidas y deja pendientes las que faltan. Una respuesta perdida no repite la petición del proveedor ese día; el siguiente día UTC permite reanudar las pendientes. Ningún fallo crea dibujos de sustitución.

Las imágenes mantienen el logo transparente, márgenes móviles y atribución discreta. El ajuste del texto se comprueba antes del archivo final. La revisión visual debe evaluar además la relación con la noticia, el orden de escenas y posibles artefactos: incluir contexto en el prompt reduce errores, pero no garantiza por sí solo la corrección visual.

Una noticia breve admite dos láminas y no se fuerza un número fijo. Hashtags, enlaces, instrucciones de revisión, repeticiones y análisis sin evidencia no ocupan láminas. El guion y las imágenes requieren revisión humana antes de compartir; no hay publicación automática.

Las ediciones entregadas se conservan como historial. Las correcciones son ediciones independientes con archivos y aprobación propios. Una edición antigua incompleta con archivos ya renderizados se pausa para no enviar un álbum mezclado. La opción administrativa editorialArtwork: true se rechaza; generateImages: true prepara una revisión con generación por lámina.

GET /admin/carousel/<id>/<plataforma> permite revisar el plan, los prompts y el estado de cada imagen; el sufijo /0 a /4 devuelve la imagen correspondiente. Ambos requieren autenticación administrativa y sus respuestas no se almacenan en cachés públicas. Los originales de IA se liberan tras siete días solo cuando todos los formatos han terminado y su entrega está confirmada. Las entregas inciertas conservan sus imágenes.
