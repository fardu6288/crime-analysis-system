# Crime in India - Big Data Analysis Project

## Overview
Comprehensive Big Data analysis of Crime in India dataset using Hadoop, Spark, MongoDB, and HBase.

## Technologies
- **Hadoop MapReduce**: Distributed batch processing
- **Apache Spark**: Fast in-memory analytics
- **MongoDB**: Document-based NoSQL database
- **HBase**: Columnar NoSQL database

## Setup
1. Install dependencies: `pip install -r requirements.txt`
2. Configure Kaggle API (see below)
3. Run: `python main.py`

## Kaggle API Setup
1. Go to https://www.kaggle.com/settings
2. Click "Create New API Token"
3. Download `kaggle.json`
4. Place in:
   - Windows: `C:\Users\<YourUsername>\.kaggle\kaggle.json`
   - Mac/Linux: `~/.kaggle/kaggle.json`
5. Set permissions (Mac/Linux): `chmod 600 ~/.kaggle/kaggle.json`

## Project Structure
- `main.py` - Main analysis pipeline
- `requirements.txt` - Python dependencies
- `data/` - Downloaded datasets
- `output/` - Analysis results
- `scripts/` - Generated Hadoop/HBase scripts