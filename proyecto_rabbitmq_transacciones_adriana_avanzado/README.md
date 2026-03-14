
Proyecto RabbitMQ Avanzado
Nombre: Adriana Stephania Lopez Lara
Carnet: 202012345

FUNCIONALIDADES AVANZADAS

1. Reglas de negocio
- monto > Q4000 → cola_rechazados
- monto <= Q4000 → flujo normal

2. Prioridades
- monto > 3000 → prioridad alta
- monto <= 3000 → prioridad normal

3. Consola muestra
- ID
- monto
- estado
- prioridad
- cola utilizada

4. Consumer muestra
- cola atendida
- ID procesado

5. Manejo de errores
si POST falla → cola_errores

EVIDENCIAS

captura prioridad alta
captura prioridad normal
captura cola_errores
