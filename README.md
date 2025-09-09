# Google Ads Data Pipeline con Airflow, Prophet y BigQuery  

## 📌 Descripción General  
Este proyecto demuestra cómo construir un **pipeline automatizado de datos en la nube**, integrando **ETL, modelado predictivo y visualización ejecutiva**.  

El flujo parte de datos publicitarios en formato CSV y finaliza en un **dashboard en Looker Studio**, permitiendo a equipos de marketing y negocio analizar métricas históricas y **predecir conversiones futuras** de manera confiable.  

👉 Consulta el dashboard aquí:  
[📊 Dashboard en Looker Studio](https://lookerstudio.google.com/u/0/reporting/698d9531-56d9-4308-8f83-ba65368bd5d1/page/TJAWF?s=oM_Q9tRNfLE)  

---

## ⚙️ Tecnologías Utilizadas  

### 🔹 Orquestación y Cloud  
<img src="https://img.shields.io/badge/Apache%20Airflow-017CEE?style=for-the-badge&logo=apacheairflow&logoColor=white"/>  
<img src="https://img.shields.io/badge/Google%20Cloud-4285F4?style=for-the-badge&logo=googlecloud&logoColor=white"/>  
<img src="https://img.shields.io/badge/BigQuery-669DF6?style=for-the-badge&logo=googlebigquery&logoColor=white"/>  
<img src="https://img.shields.io/badge/Looker%20Studio-1A73E8?style=for-the-badge&logo=looker&logoColor=white"/>  

### 🔹 Librerías de Python para Ciencia de Datos  
<img src="https://img.shields.io/badge/Pandas-150458?style=for-the-badge&logo=pandas&logoColor=white"/>  
<img src="https://img.shields.io/badge/Numpy-013243?style=for-the-badge&logo=numpy&logoColor=white"/>  
<img src="https://img.shields.io/badge/Prophet-009688?style=for-the-badge&logoColor=white"/>  
<img src="https://img.shields.io/badge/Scikit--Learn-F7931E?style=for-the-badge&logo=scikit-learn&logoColor=white"/>  

---

## 🚀 Flujo del Pipeline  
El pipeline automatizado sigue este proceso:  

1. **Extracción** → lectura del CSV con métricas de Google Ads.  
2. **Carga cruda (Raw Layer)** → almacenamiento inicial en Google Cloud Storage.  
3. **Transformación y limpieza** → estandarización de campañas, normalización de fechas, cálculo de conversion rate, depuración de nulos.  
4. **Carga procesada (Clean Layer)** → almacenamiento de datos limpios en GCS.  
5. **BigQuery (Clean Layer)** → creación de dataset y tablas para consultas analíticas.  
6. **Forecast con Prophet** → predicción de conversiones por campaña y keyword con intervalos de confianza.  
7. **BigQuery (Forecast Layer)** → creación de tablas con resultados de predicción.  
8. **Dashboard en Looker Studio** → visualización ejecutiva con métricas históricas y proyecciones.  

---

## 📈 Impacto y Resultados  
- **Automatización completa**: orquestación con Airflow, eliminando pasos manuales.  
- **Capas de datos confiables**: separación Raw vs Clean siguiendo buenas prácticas de data engineering.  
- **Predicciones accionables**: Prophet genera proyecciones para planificación de marketing.  
- **Análisis en tiempo real**: integración directa con Looker Studio para stakeholders no técnicos.  

---
