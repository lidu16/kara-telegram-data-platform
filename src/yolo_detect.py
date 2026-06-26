"""
src/yolo_detect.py

YOLOv8 Object Detection for Telegram Images
Detects objects, categorizes images, and stores results in PostgreSQL
"""

import os
import json
import pandas as pd
from pathlib import Path
from ultralytics import YOLO
from sqlalchemy import create_engine, text
from dotenv import load_dotenv
import cv2

# Load environment variables
load_dotenv()

# Configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "medical_warehouse")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASSWORD = os.getenv("DB_PASSWORD", "postgres")

# Connect to PostgreSQL
DATABASE_URL = f"postgresql://{DB_USER}:{DB_PASSWORD}@{DB_HOST}:{DB_PORT}/{DB_NAME}"
engine = create_engine(DATABASE_URL)

# Load YOLO model (nano version for speed)
model = YOLO("yolov8n.pt")

# Project paths
PROJECT_ROOT = Path(__file__).parent.parent
IMAGES_PATH = PROJECT_ROOT / "data" / "raw" / "images"

def categorize_image(detected_classes):
    """Categorize image based on detected objects"""
    if 'person' in detected_classes and any(c in detected_classes for c in ['bottle', 'cup', 'phone']):
        return 'promotional'
    elif any(c in detected_classes for c in ['bottle', 'cup', 'phone']):
        return 'product_display'
    elif 'person' in detected_classes:
        return 'lifestyle'
    else:
        return 'other'

def process_images():
    """Process all images with YOLO"""
    print("=" * 60)
    print("🚀 Starting YOLO Object Detection")
    print("=" * 60)
    
    # Get images from database
    query = """
    SELECT message_id, image_path, channel_name
    FROM raw.telegram_messages
    WHERE image_path IS NOT NULL AND image_path != ''
    """
    
    images = pd.read_sql(query, engine)
    print(f"📸 Found {len(images)} images to process")
    
    if len(images) == 0:
        print("⚠️ No images found. Run the scraper first!")
        return
    
    # Process each image
    results_data = []
    processed_count = 0
    
    for idx, row in images.iterrows():
        image_path = Path(row['image_path'])
        
        # Build full path (image_path is relative to project root)
        full_path = PROJECT_ROOT / image_path
        
        if not full_path.exists():
            print(f"⚠️ Image not found: {full_path}")
            continue
        
        try:
            # Run YOLO detection
            results = model(full_path, verbose=False)
            
            # Extract detections
            detections = []
            detected_classes = []
            
            for r in results:
                if r.boxes is not None:
                    for box in r.boxes:
                        class_id = int(box.cls[0])
                        confidence = float(box.conf[0])
                        class_name = model.names[class_id]
                        detections.append({
                            'class_name': class_name,
                            'confidence': round(confidence, 3)
                        })
                        detected_classes.append(class_name)
            
            # Categorize the image
            category = categorize_image(detected_classes)
            
            results_data.append({
                'message_id': int(row['message_id']),
                'channel_name': row['channel_name'],
                'category': category,
                'num_detections': len(detections),
                'detections_json': json.dumps(detections)
            })
            
            processed_count += 1
            if processed_count % 5 == 0:
                print(f"   Processed {processed_count}/{len(images)} images")
            
        except Exception as e:
            print(f"❌ Error processing {full_path.name}: {e}")
    
    print(f"✅ Processed {processed_count} images")
    
    # Save results to DataFrame
    df_results = pd.DataFrame(results_data)
    
    if len(df_results) == 0:
        print("⚠️ No results to save")
        return
    
    # Save to CSV
    csv_path = PROJECT_ROOT / "data" / "yolo_results.csv"
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    df_results.to_csv(csv_path, index=False)
    print(f"💾 Results saved to {csv_path}")
    
    # Load into PostgreSQL
    print("📥 Loading results into PostgreSQL...")
    
    with engine.connect() as conn:
        # Create table if not exists
        conn.execute(text("""
            CREATE TABLE IF NOT EXISTS raw.yolo_detections (
                message_id BIGINT,
                channel_name VARCHAR(100),
                category VARCHAR(50),
                num_detections INT,
                detections_json TEXT,
                processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """))
        conn.commit()
        
        # Clear existing data (optional)
        conn.execute(text("TRUNCATE TABLE raw.yolo_detections"))
        conn.commit()
    
    # Insert data
    for _, row in df_results.iterrows():
        with engine.connect() as conn:
            conn.execute(text("""
                INSERT INTO raw.yolo_detections 
                (message_id, channel_name, category, num_detections, detections_json)
                VALUES (:message_id, :channel_name, :category, :num_detections, :detections_json)
            """), {
                'message_id': row['message_id'],
                'channel_name': row['channel_name'],
                'category': row['category'],
                'num_detections': row['num_detections'],
                'detections_json': row['detections_json']
            })
            conn.commit()
    
    print(f"✅ Loaded {len(df_results)} records into raw.yolo_detections")
    
    # Summary
    print("\n" + "=" * 60)
    print("📊 YOLO Detection Summary")
    print("=" * 60)
    summary = df_results['category'].value_counts()
    for category, count in summary.items():
        print(f"  📌 {category}: {count} images")
    print("=" * 60)

if __name__ == "__main__":
    process_images()
