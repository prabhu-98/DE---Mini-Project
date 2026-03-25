# Orchestration Guide: Fabric Pipeline Setup

## Overview
This guide explains how to create a **Microsoft Fabric Pipeline** that orchestrates all 4 notebooks in sequence.

## Pipeline Architecture

```
[Pipeline: DE_MiniProject_Pipeline]
    │
    ├── Stage 1: 01_bronze_ingestion    (Bronze Layer)
    │       │ ✅ Success
    │       ▼
    ├── Stage 2: 02_silver_cleansing    (Silver Layer)
    │       │ ✅ Success
    │       ▼
    ├── Stage 3: 03_gold_modeling       (Gold Layer)
    │       │ ✅ Success
    │       ▼
    └── Stage 4: 04_curated_kpis       (Curated Layer)
            │ ✅ Success
            ▼
        [Pipeline Complete]
```

## Step-by-Step Instructions

### Step 1: Create the Pipeline
1. Go to your **Microsoft Fabric workspace**
2. Click **+ New** → **Data Pipeline**
3. Name it: `DE_MiniProject_Pipeline`

### Step 2: Add Notebook Activities
For each notebook, add a **Notebook activity** to the pipeline canvas:

1. In the pipeline editor, click **Activities** → **Notebook**
2. Drag it onto the canvas
3. In the **Settings** tab:
   - **Notebook**: Select `01_bronze_ingestion`
   - **Lakehouse**: Select your project Lakehouse
4. Name the activity: `Bronze_Ingestion`

5. Repeat for `02_silver_cleansing` (name: `Silver_Cleansing`)
6. Repeat for `03_gold_modeling` (name: `Gold_Modeling`)
7. Repeat for `04_curated_kpis` (name: `Curated_KPIs`)

### Step 3: Connect Activities (Sequential Execution)
1. Hover over the **Bronze_Ingestion** activity → a green checkmark arrow appears on the right
2. **Drag** the green arrow to **Silver_Cleansing**
3. Drag **Silver_Cleansing** green arrow → **Gold_Modeling**
4. Drag **Gold_Modeling** green arrow → **Curated_KPIs**

> This creates a **success dependency chain**: each notebook runs only after the previous one succeeds.

### Step 4: Add Error Handling (Optional)
1. For each activity, you can add a **red X** connection to a **Fail activity** or **Email notification**
2. This ensures you get notified if any notebook fails

### Step 5: Validate and Run
1. Click **Validate** in the toolbar to check for errors
2. Click **Run** to execute the pipeline manually
3. Monitor the **Output** tab to see progress

### Step 6: Schedule (Optional)
1. Click **Schedule** in the pipeline toolbar
2. Set frequency (daily, weekly, etc.)
3. Set the start time
4. Click **Apply**

## Expected Runtime
- Bronze: ~1-2 minutes
- Silver: ~2-3 minutes
- Gold: ~2-3 minutes
- Curated: ~2-3 minutes
- **Total: ~7-11 minutes**

## Troubleshooting
| Issue | Solution |
|-------|----------|
| Notebook not found | Ensure all 4 notebooks are created in the workspace |
| Lakehouse not attached | Attach the Lakehouse in each notebook's settings |
| Schema errors | Run notebooks manually in order first to create schemas |
| Timeout | Increase the activity timeout in pipeline settings (default 72 hours) |
