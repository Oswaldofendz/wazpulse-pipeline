# WaCapital: investigación y aplicación editorial

## Doble imagen para X: 2 de diciembre de 2026

Las referencias aportadas muestran dos imágenes adyacentes con funciones distintas: persona o activo, y contexto de la noticia o gráfico. El texto principal vive en el tuit; las imágenes tienen poco texto, recortes claros y una relación inmediata entre ambas. Este análisis describe el estilo visual de las referencias, no demuestra una mejora de alcance.

La versión 0.25.0 añade «Doble imagen» junto a cada opción de portada de X. Conserva la selección del texto y entrega dos archivos verticales 4:5 de 1080 × 1350, comprimidos como JPEG para mantener buena calidad fotográfica y poco peso. Las imágenes se envían en un solo grupo y un control separado permite aprobarlas. Las ediciones ya terminadas conservan su formato; volver a abrir un borrador de X pendiente actualiza sus opciones sin generar imágenes.

La primera imagen representa al protagonista y la segunda su contexto. El catálogo inicial incluye retratos identificados de Donald Trump, JD Vance, Jerome Powell, Warren Buffett, Jensen Huang y Bernie Sanders. Se usan como fotos de archivo, con autor y licencia; los registros están en `assets/news-portraits-credits.json`. Los retratos adicionales se descargan desde direcciones fijas de Wikimedia y se guardan en la caché, evitando gastar IA y aumentar el tamaño del Worker. [Powell](https://commons.wikimedia.org/wiki/File:Jerome_H._Powell,_Federal_Reserve_Chair.jpg), [Buffett](https://commons.wikimedia.org/wiki/File:Warren_Buffett_at_the_2015_SelectUSA_Investment_Summit_(cropped).jpg), [Huang](https://commons.wikimedia.org/wiki/File:Jensen_Huang_(cropped)_(2024).jpg), [Sanders](https://commons.wikimedia.org/wiki/File:Bernie_Sanders.jpg). Fuera del catálogo, el contenido visual se apoya en el sujeto y los datos de la noticia; no se atribuye una foto de otra persona.

Los dos prompts de IA tienen funciones distintas y conservan el titular y extracto como datos de referencia. Se evita repetir la misma imagen. Para activos que suben o bajan, la dirección procede del titular original. Con una cotización guardada válida se dibujan exclusivamente los datos y muestras disponibles, con período y hora; sin muestras suficientes no se inventa una curva. Un gráfico generado que solo ilustra la dirección lleva una indicación visible de que es una ilustración sin cotización. Las noticias de propuestas, negaciones o demandas judiciales no se convierten por coincidencia de palabras en una caída de precio.

Cada imagen tiene una identidad y caché propias dentro de los proveedores gratuitos existentes. Si falta la segunda, se conserva la primera. No hay un aumento de límites ni servicios de pago nuevos. La elección de formato se guarda junto al texto de forma atómica; pulsaciones posteriores no mezclan formatos. Se conserva la protección frente a entregas inciertas y no se vuelve a subir un álbum cuya recepción no se confirmó.

El enlace móvil solo se habilita después de la aprobación. Vincula los dos archivos, su orden y el texto elegidos; cambiar o perder uno invalida el acceso al par. La página precarga ambos archivos antes de compartir, muestra dos vistas previas y permite descargar cada uno por separado. Cuando el móvil o X no aceptan ambos, se conserva la alternativa de adjuntarlos manualmente y copiar el texto. El usuario debe revisar que X reciba el texto y las dos imágenes antes de publicar.

Validación: 383 pruebas automatizadas aprobadas, incluidas selección, generación y caché independientes, espera por cupo, álbum y control, aprobación, acceso a ambos archivos, carga incompleta, JPEG/PNG y compatibilidad con enlaces anteriores. El paso de producción conserva margen bajo el límite de solicitudes del Worker gratuito. Las vistas previas del propietario no seleccionan ni aprueban un formato y no envían publicaciones. Se revisaron cuatro JPEG renderizados en producción: Bitcoin y movimiento ilustrativo, y retrato de archivo de Trump con contexto de comercio exterior. En una página local aislada se verificaron las dos vistas previas, el botón de compartir texto y dos imágenes, y las dos descargas. El envío final a X depende del menú de compartir del dispositivo y no se publicó durante estas pruebas. La vista previa respeta la pausa de 25 segundos compartida con la producción para evitar lanzamientos seguidos del navegador.

Revisión más reciente: 1 de diciembre de 2026. La revisión inicial del 18 de noviembre se conserva debajo.

## Revisión y aplicación del 1 de diciembre

La investigación no aporta una fórmula universal de viralidad. [TikTok explica](https://support.tiktok.com/en/using-tiktok/exploring-videos/how-tiktok-recommends-content) que el tiempo visto, ver completo o saltar y las interacciones participan en recomendaciones personalizadas. El [repositorio oficial actual de X](https://github.com/xai-org/x-algorithm/blob/main/README.md) describe predicciones de interacción y atención, además de señales negativas; no debemos convertirlas en pesos fijos para WaCapital. La [guía de X para empresas](https://business.x.com/en/basics/get-your-business-started-with-x) recomienda claridad y conversación pertinente. Las [Creative Codes de TikTok](https://ads.tiktok.com/business/en/creative-codes?redirected=1) orientan composición vertical, zonas de interfaz y apertura, desarrollo y cierre, pero son recomendaciones publicitarias, no una prueba de ponderaciones orgánicas. [Meta en enero de 2026](https://about.fb.com/news/2026/01/2026-ai-drives-performance/) destaca contenido original y oportuno; no se extrapolan sus cifras a esta cuenta.

Se aplicaron cinco pasos en orden, registrados en [optimization-plan.json](optimization-plan.json):

1. Auditar investigación y detectar preguntas genéricas, repetición temática y restricciones de guion contradictorias.
2. Ordenar candidatos por actualidad, pertinencia, concreción y variedad. Preservar alertas urgentes, cambios numéricos y cambios de dirección. El diagnóstico privado `/admin/content-selection` explica el orden y declara que no dispone de demanda de búsquedas ni resultados reales de publicaciones. Conserva una sola lectura acotada de candidatos e historial y no añade solicitudes de IA.
3. Dar prioridad al hecho concreto en X, conservar frases completas y retirar preguntas automáticas genéricas. Ofrecer una pregunta específica solo si comparte referencias de la noticia, o contexto factual cuando cabe. Las variantes ya elegidas conservan su texto.
4. Sustituir la exigencia uniforme de 11–15 palabras por beat por un rango de 7–24 y una guía de ritmo variable, manteniendo el presupuesto total. Abrir con protagonista y cambio, aportar información en el cierre y rechazar introducciones vacías en guiones nuevos. Se mantienen los controles de cifras, atribución y negación y los guiones y voces guardados. Las indicaciones de escena física preceden al contexto completo en el prompt fotográfico. Se normalizan las uniones entre planos para evitar continuaciones como «febrero, Y». Esto modifica la escritura, no el motor de voz.
5. Añadir a `/auditoria` tiempo medio visto, finalización y relación tiempo visto/duración. Las medias se ponderan por visualizaciones de muestras conocidas; los campos vacíos siguen desconocidos. La relación puede superar el 100 % por repeticiones. La duración es opcional, de modo que el historial anterior sigue siendo compatible.

Validación: 341 pruebas automatizadas aprobadas y un registro ficticio aislado en el navegador (1.000 visualizaciones, 8 s vistos, 20 s de duración, 40 % de finalización) mostró los resultados esperados y persistió al recargar. También se comprobó un guion real de 55 palabras con la política nueva, sin crear voz ni clips y conservando intacta la narración terminada. La versión 0.23.0 está desplegada y verificada. No se conectaron estadísticas de cuentas ni se midió una mejora real de alcance. La siguiente evaluación requiere registrar resultados a las 24 horas y a los 7 días, comparando dentro de la misma plataforma, formato y ventana de observación. Las diferencias entre temas y tamaños de muestra impiden atribuir causalidad a una sola variante. No hay un ganador demostrado todavía.

## Investigación inicial

## Qué explican las plataformas

**TikTok.** Su documentación describe recomendaciones personalizadas a partir de interacciones, información del contenido y contexto de la cuenta. Ver completo o saltar, compartir, comentar y el tiempo visto figuran entre las señales; para muchos usuarios, las interacciones pesan más que otras categorías. Las ponderaciones pueden variar. No publica una fórmula que convierta un diseño en viral. La documentación de vídeo no prueba una duración óptima universal para carruseles de fotos. [Fuente oficial](https://support.tiktok.com/en/using-tiktok/exploring-videos/how-tiktok-recommends-content).

**Instagram.** Meta describe varias fases para seleccionar y ordenar candidatos de Explore según su relevancia para cada persona. Su explicación general incluye la probabilidad de compartir entre varias predicciones; no ofrece un multiplicador fijo universal. Los documentos técnicos consultados son de 2023 y explican el funcionamiento general, no todos los detalles del sistema actual. [Explore](https://engineering.fb.com/2023/08/09/ml-applications/scaling-instagram-explore-recommendations-system/), [explicación de Meta](https://about.fb.com/news/2023/06/how-ai-ranks-content-on-facebook-and-instagram/).

**X.** La página de recomendaciones enumera intereses, red de contactos, temas, publicaciones con las que se interactúa y contenido popular en esa red. Explica que ninguna señal tiene siempre un peso superior fijo. Las tendencias reflejan conversaciones emergentes. Esto respalda claridad, relevancia temática y conversación útil; no demuestra que llenar el texto de etiquetas mejore el alcance. [Fuente oficial](https://help.x.com/en/rules-and-policies/recommendations).

## Decisiones de WaCapital derivadas de esa investigación

Son hipótesis editoriales para probar con las cuentas, no factores internos de las plataformas:

1. Portada con protagonista, hecho y una cifra principal cuando exista. Dos enfoques identificables: dato protagonista o contraste. La asignación permanece estable en los reintentos.
2. Una función distinta por lámina: movimiento, recorrido y comparación. Cuando falta un comparable, se muestran extremos observados o la referencia, según los datos disponibles.
3. Imágenes horizontales únicas para X; 4:5 para Instagram; 9:16 con zona central protegida para TikTok. Texto grande, contraste alto y comprobación de desbordamiento antes de entregar.
4. Gráficos originales hechos con cotizaciones guardadas. Ejes completos, horas, unidades y referencias explícitas. No se comparan activos con referencias diferentes ni cotizaciones antiguas. Una caída no permite inventar su causa.
5. Guiones en español con fragmentos de fuente numerados, nombres y cifras conservados. Pregunta específica al final; hasta dos etiquetas relacionadas. Revisión humana antes de publicar.
6. Una redacción válida se reutiliza entre Instagram y TikTok; los gráficos de mercado no consumen generación de imágenes ni llamadas de redacción. Los límites diarios se mantienen.

## Medición para mejorar con resultados reales

El auditor permite clasificar el gancho y registrar compartidos, guardados, exposición y alcance único, además de las métricas de consumo que ofrezca cada plataforma. Las tasas por visualizaciones y por alcance permanecen separadas. Los campos no disponibles se dejan vacíos.

Durante las próximas dos semanas: registrar cada publicación a las 24 horas y a los siete días; comparar dentro de la misma red, formato y ventana; alternar ganchos entre noticias comparables, sin duplicar el mismo post como supuesto experimento. Revisar mediana de exposición, compartidos por 1.000 y guardados por 1.000. Tres publicaciones por grupo son solo un mínimo práctico inicial, sin significación estadística garantizada. El auditor informa señales observadas y no declara causalidad ni predice viralidad.

## Corrección de la redacción

El identificador que mezclaba las variantes fp8 y fast de Llama 3.1 no aparece en el catálogo consultado. Se sustituyó por modelos documentados: Llama 3.3 70B FP8 Fast para guiones estructurados y Llama 3.2 3B para titulares. Se comprueba la fuente tras la generación y se conserva un estado de error reducido para diagnóstico. [Catálogo](https://developers.cloudflare.com/workers-ai/models/), [JSON estructurado](https://developers.cloudflare.com/workers-ai/features/json-mode/).
