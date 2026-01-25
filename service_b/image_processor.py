"""
Image Processing Module
-----------------------
Uses Pillow to transform images:
1. Resize to max dimensions (preserving aspect ratio)
2. Convert to grayscale
3. Compress as JPEG
"""

from PIL import Image
import io
import os
import time


def process_image(
    image_bytes: bytes,
    job_id: str,
    output_dir: str = "results",
    max_size: int = 1920,
    quality: int = 85
) -> dict:
    """
    Process an image: resize, convert to grayscale, and compress.
    
    Args:
        image_bytes: Raw image data as bytes
        job_id: Unique job identifier (used for output filename)
        output_dir: Directory to save processed image
        max_size: Maximum width or height in pixels
        quality: JPEG compression quality (1-100)
    
    Returns:
        dict with keys: success, result_path, processing_time_ms, error
    """
    start_time = time.time()
    
    try:
        # Step 1: Load image from bytes
        # PIL can auto-detect format (JPEG, PNG, etc.)
        image = Image.open(io.BytesIO(image_bytes))
        
        # Step 2: Calculate new dimensions (preserve aspect ratio)
        # If image is 4000x3000 and max_size=1920:
        #   ratio = 1920/4000 = 0.48
        #   new size = 1920x1440
        width, height = image.size
        if width > max_size or height > max_size:
            ratio = min(max_size / width, max_size / height)
            new_width = int(width * ratio)
            new_height = int(height * ratio)
            image = image.resize((new_width, new_height), Image.LANCZOS)
        
        # Step 3: Convert to grayscale
        # "L" mode = 8-bit pixels, grayscale
        image = image.convert("L")
        
        # Step 4: Ensure output directory exists
        os.makedirs(output_dir, exist_ok=True)
        
        # Step 5: Save as compressed JPEG
        output_filename = f"{job_id}.jpg"
        output_path = os.path.join(output_dir, output_filename)
        
        # Convert to RGB for JPEG (grayscale L mode works, but RGB is more compatible)
        image_rgb = image.convert("RGB")
        image_rgb.save(output_path, "JPEG", quality=quality, optimize=True)
        
        processing_time_ms = int((time.time() - start_time) * 1000)
        
        return {
            "success": True,
            "result_path": output_path,
            "result_filename": output_filename,
            "processing_time_ms": processing_time_ms,
            "error": None
        }
        
    except Exception as e:
        processing_time_ms = int((time.time() - start_time) * 1000)
        return {
            "success": False,
            "result_path": None,
            "result_filename": None,
            "processing_time_ms": processing_time_ms,
            "error": str(e)
        }
