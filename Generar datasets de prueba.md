# Generacion de datasets RDF con BSBM Tools 0.2 (Linux)

Este documento describe como generar los datasets RDF de **capacidad** utilizados como referencia en el articulo sobre SPARQL2Flink con HDT. Los comandos corresponden a BSBM Tools **v0.2**, empleando la combinacion de opciones `-fc`, `-pc`, `-ud` y `-fn`.

> **Importante:** el parametro `-pc` controla el numero de productos del generador, no el numero exacto de triples.

## 1. Requisitos

Disponer de Java, Apache Ant, `wget` y `unzip`. En una distribucion Debian/Ubuntu con OpenJDK 11 disponible:

```bash
sudo apt update
sudo apt install -y openjdk-11-jdk ant unzip wget
java -version
ant -version
```

## 2. Descargar y preparar BSBM Tools 0.2

```bash
mkdir -p ~/bsbm
cd ~/bsbm

wget -O bsbmtools-v0.2.zip \
  https://downloads.sourceforge.net/project/bsbmtools/bsbmtools/bsbmtools-0.2/bsbmtools-v0.2.zip

unzip bsbmtools-v0.2.zip
cd bsbmtools-0.2
ant
chmod +x generate
```

El paquete y la version estan disponibles en SourceForge: https://sourceforge.net/projects/bsbmtools/files/bsbmtools/bsbmtools-0.2/bsbmtools-v0.2.zip/download

## 3. Generar datasets de prueba

Ejecutar los comandos desde el directorio `bsbmtools-0.2`. Se generan archivos N-Triples (`.nt`); no se necesita realizar una conversion adicional a HDT para documentar el conjunto de entrada.

### Dataset de referencia de 10 GB

```bash
./generate -fc -pc 117650 -ud -fn dataset10GB
```

Resultado obtenido: aproximadamente **10 GB**, **41.341.426 triples**.

### Dataset de referencia de 12 GB

```bash
./generate -fc -pc 141200 -ud -fn dataset12GB
```

Resultado obtenido: aproximadamente **12 GB**, **49.589.317 triples**.

### Dataset de referencia de 21 GB

```bash
./generate -fc -pc 245850 -ud -fn dataset21GB
```

Resultado obtenido: aproximadamente **21 GB**, **86.242.958 triples**.

**Nota:** las cantidades y los tamanos anteriores corresponden a los datasets originales y deben verificarse en cada ejecucion. Pueden existir diferencias por version, configuracion y salida efectiva del generador. Se requiere espacio de disco suficiente para los datos, sus archivos auxiliares y las operaciones posteriores.

## 4. Verificar salidas en Linux

```bash
ls -lh dataset10GB* dataset12GB* dataset21GB*
du -h dataset10GB.nt dataset12GB.nt dataset21GB.nt
wc -l dataset10GB.nt dataset12GB.nt dataset21GB.nt
sha256sum dataset10GB.nt dataset12GB.nt dataset21GB.nt > checksums.sha256
java -version 2> version_java.txt
```

En la salida usual N-Triples, cada linea RDF completa corresponde a un triple. Si el generador produce nombres distintos o varios archivos, adaptar las rutas de verificacion y documentar los archivos resultantes. Los valores comprobados y las sumas SHA-256 deben registrarse en el repositorio junto con la fecha de generacion.

## Referencias

* BSBM Tools v0.2, SourceForge: https://sourceforge.net/projects/bsbmtools/
* Ejemplo de instalacion de BSBM v0.2 con Apache Ant: https://perso.limos.fr/\~maburon/projects/het2onto-benchmark/bsbm/loading-instructions.html