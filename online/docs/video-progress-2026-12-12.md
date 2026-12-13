# Mejora de metraje, continuidad y consumo

Actualización posterior: [plan y resultados del 13 de diciembre](video-action-plan-2026-12-13.md). La versión 0.47.9 activa el guion v13 y los controles de hechos para solicitudes nuevas, conserva Jorge aprobado y añade la comparación financiera. Las cifras de esta página corresponden a la prueba solar anterior.

## Completado

1. Selección visual por frase sobre todo el catálogo. Las categorías antiguas dejan de ocultar clips pertinentes. Se conserva la selección anterior como respaldo. El contexto permite reconocer mantenimiento de una instalación solar y priorizar presupuestos al hablar de financiación; «datos» o «panel de expertos» no activan por sí solos servidores o paneles solares.
2. Tres planos nuevos verificados: cubierta solar, manos con herramienta sobre un panel y lectura de documentos recortada para evitar asociar a una persona de recurso con el protagonista. Catálogo total: 20 clips.
3. Catálogo completo compilado como recursos estáticos: 18.032.087 bytes, con comprobación de preparación, integridad, autor y licencia. La producción no necesita recortar estos clips ni depender de la disponibilidad del origen. La recopilación es un paso de construcción del software; el bot continúa en la nube.
4. Audio guardado leído mediante representación hexadecimal y copiado dentro de la base de datos en las comparaciones. Se evita expandir cientos de miles de bytes como una lista de números. Una prueba de 600 KB confirma reutilización sin sintetizar de nuevo.
5. Esperas de navegador tipificadas y comprobadas con sus límites activos. El diagnóstico real mostró 600,853 segundos usados y un error genérico «Rate limit exceeded»: el consumo acredita agotamiento diario en esa prueba. El código anterior lo suponía a partir del mensaje; ahora distingue ese caso de frecuencia y concurrencia y consulta el consumo antes de abrir sesiones.
6. Informes con voz real, pertinencia solo de los clips seleccionados, tiempos de preparación/lectura/montaje y tramo continuo más largo de gráficos. Estas métricas no miden viralidad ni comprensión semántica.
7. 609 tests unitarios aprobados, integridad de los 20 archivos verificada y codificación real de prueba con un clip y dos tarjetas: 369 fotogramas, H.264/AAC, 1080 × 1920. Se añade verificación automática de estos controles en GitHub para los cambios de software, sin secretos. Se corrige también el desbordamiento de palabras largas en las unidades de las cifras.

## Comparación visual

La edición `footage`, con temperatura 0,5, reutiliza exactamente el guion, el audio de Jorge y los subtítulos de la muestra anterior. No requiere otra generación de guion, voz ni alineación. Las cinco escenas disponen de metraje pertinente. La preparación pendiente se completó con recursos estáticos aun con la cuota del navegador agotada; el montaje final respeta la renovación del proveedor.

La prueba de calidad con el mismo guion y audio produjo 37,33 segundos: 25 segundos de metraje y 12,33 de gráficos, frente a los 10/27,33 segundos de la anterior. El tramo continuo más largo de gráficos es de 2,87 segundos. Se revisaron encuadres y subtítulos.

La copia final en Cloudflare completó el montaje el 13 de diciembre y confirmó esas mismas mediciones: MP4 de 6.496.465 bytes, 1120 fotogramas a 30 fps, 1080 × 1920, H.264/AAC y cinco clips sin claves repetidas. La sesión de montaje midió 34,37 segundos de tiempo de pared: 31,99 s de codificación, 0,94 s de transferencia de entrada y 0,96 s de lectura. Esto no equivale por sí solo a segundos facturados por el proveedor. En esta edición la preparación inicial de dos clips ya estaba terminada; los otros tres se obtuvieron del catálogo estático, sin navegador. No se hicieron nuevas solicitudes de guion, síntesis o alineación.

| Medición | Anterior | Revisada en la nube |
|---|---:|---:|
| Duración | 37,33 s | 37,33 s |
| Metraje | 10 s | 25 s |
| Gráficos | 27,33 s | 12,33 s |
| Proporción de metraje | 27 % | 67 % |
| Mayor tramo seguido de gráficos | No medido | 2,87 s |

Las comprobaciones automáticas en Linux también finalizaron correctamente: [Video quality checks](https://github.com/Oswaldofendz/wazpulse-pipeline/actions/runs/49042392316).

En la versión 0.47.4 están activados para las nuevas solicitudes el catálogo estático, la selección visual por frase, la composición limpia y las mediciones. La voz aprobada se conserva; el guion v13 y la variante de Jorge siguen en el laboratorio.

## Pendiente

- Revisar resultados sobre más noticias reales y medir los tramos de gráficos cuando el tema disponga de menos metraje. La copia de producción de la noticia fija ya está contrastada y las opciones revisadas están activadas para nuevas solicitudes.
- Comparar narraciones a oído, con voz real confirmada. La dirección editorial por beat todavía no cambia la prosodia por segmento.
- Añadir más material verificado para protagonistas y temas menos cubiertos. Si no encaja un clip se conserva una tarjeta, sin inventar escenas ni cifras.
- Evaluar un montaje independiente de Browser Run si la demanda supera su tiempo gratuito. No se ha conectado otro servidor de producción. GitHub Actions se reserva para pruebas del software.

Fuentes del catálogo: [licencia de Pexels](https://www.pexels.com/license/), [trabajo técnico](https://www.pexels.com/video/man-mounting-a-solar-panel-with-socket-wrench-8853517/), [lectura de documentos](https://www.pexels.com/video/a-woman-reading-a-file-7593269/), [cubierta solar](https://www.pexels.com/video/solar-panels-on-the-roof-9790192/). Los permisos y atribuciones de cada fuente, incluido el archivo IBM bajo CC BY 3.0, se conservan en el manifiesto y en los créditos de los vídeos.

Límites contrastados con [Cloudflare Browser Run](https://developers.cloudflare.com/browser-run/limits/). Se verificó también en una prueba separada un guion de Groq con esquema estricto y revisión factual aprobada; no se sustituyó el guion ni el audio de la comparación.
