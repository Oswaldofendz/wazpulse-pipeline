# Evaluación de recomendaciones y plan por fases

Se conserva la configuración aprobada como respaldo y todas las variantes nuevas requieren flags explícitos. No se contratan planes, no se ejecutan modelos locales y no se publican pruebas en redes.

| Propuesta | Decisión |
|---|---|
| Prompt compacto, límites únicos, datos separados y dirección por bloque | Aplicar con VIDEO_SCRIPT_V13_ENABLED. Contexto de hasta 2200 caracteres y metadatos role/tone/pauseAfter. |
| JSON Schema estricto en Groq | Compatible con gpt-oss-120b según documentación. Opt-in GROQ_STRUCTURED_OUTPUT_ENABLED, objetos cerrados y validación factual adicional. Un 400 confirmado permite volver al formato anterior. |
| Revisor factual | Mantener el anterior para v12; lista general para v13, siempre temperatura 0. Un formato JSON correcto no prueba veracidad. |
| Etiquetas break/emphasis arbitrarias en Edge | No aplicar: el servicio de consumo limita el SSML. No confundirlo con las capacidades de Azure. |
| Jorge más lento, xml:lang es-MX y recortes conservadores | Probar en una identidad de caché distinta; nunca reemplazar grabaciones aprobadas. |
| Sintetizar cada bloque con variación aleatoria | No activar por defecto: multiplica solicitudes y puede cortar cláusulas. Cualquier ensayo debe ser determinista y por oraciones completas, no por palabras. |
| Clips de 2,5–3 s para todo | Aplicar como tope opcional, no como aceleración, bucle o congelación. Si falta metraje relacionado, usar un gráfico documental. |
| Búsqueda automática de Pexels | Requiere acceso API. Primero puntuar el catálogo ya revisado por frase y evitar sustituciones genéricas. |
| Audio, música y −14 LUFS | Mezcla opcional con cama original y ducking. No afirmar LUFS sin un medidor conforme; registrar RMS y pico medidos. |
| Chatterbox es-MX | El modelo y demo existen y el modelo tiene licencia MIT. Desactivado: la disponibilidad gratuita del servidor y el consumo de GPU deben verificarse antes de conectarlo. No es un respaldo de cuota independiente. |

Orden: (1) prompt/schema y pruebas; (2) perfil de Jorge y pausas; (3) selección visual y montaje; (4) noticia fija, muestras privadas antes/después e informe. Commits por fase. La comparación editorial y auditiva requiere revisión de los resultados, no solo tests.

Fuentes verificadas: [Groq Structured Outputs](https://console.groq.com/docs/structured-outputs), [edge-tts](https://github.com/rany2/edge-tts), [Chatterbox es-MX](https://huggingface.co/ResembleAI/Chatterbox-Multilingual-es-mx-latam).
