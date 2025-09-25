# Customer Transaction Pipeline

โปรเจกต์นี้คือ ETL Pipeline ที่สร้างด้วย Apache Airflow เพื่อประมวลผลข้อมูลธุรกรรมของลูกค้า โดยดึงข้อมูลจากหลายแหล่ง, แปลงข้อมูล, และโหลดเข้าสู่ Data Warehouse (Google BigQuery)

## ภาพรวมของ Pipeline

Pipeline นี้ถูกออกแบบมาเพื่อทำงานตามลำดับขั้นตอน (DAG - Directed Acyclic Graph) ชื่อ `workshop5` ซึ่งประกอบด้วย 4 ขั้นตอนหลัก:

1.  **Extract (ดึงข้อมูล)**:
    *   ดึงข้อมูลธุรกรรม, ลูกค้า, และสินค้าจากฐานข้อมูล MySQL
    *   ดึงข้อมูลอัตราแลกเปลี่ยนเงินตรา (GBP to THB) จาก API ภายนอก

2.  **Transform (แปลงข้อมูล)**:
    *   รวมข้อมูลจาก MySQL ทั้ง 3 ตาราง (transaction, product, customer) เข้าด้วยกัน
    *   นำข้อมูลที่ได้มารวมกับข้อมูลอัตราแลกเปลี่ยนตามวันที่
    *   คำนวณคอลัมน์ใหม่: `total_amount` (ราคารวม) และ `thb_amount` (ราคารวมแปลงเป็นสกุลเงินบาท)
    *   จัดระเบียบและเปลี่ยนชื่อคอลัมน์เพื่อให้เข้าใจง่าย

3.  **Load (โหลดข้อมูล)**:
    *   บันทึกข้อมูลที่ผ่านการประมวลผลแล้วลงใน Google BigQuery

## ขั้นตอนการทำงาน (Tasks)

DAG `workshop5` ประกอบด้วย Task ต่อไปนี้:

1.  `get_data_from_mysql`:
    *   เชื่อมต่อกับ MySQL ผ่าน Connection ID `mysql_default`
    *   ดึงข้อมูลจากตาราง `product`, `customer`, และ `transaction`
    *   รวมข้อมูลทั้ง 3 ตาราง และบันทึกผลลัพธ์เป็นไฟล์ Parquet (`transaction_data_merged.parquet`) ไปยัง GCS

2.  `get_conversion_rate`:
    *   เรียกใช้ API เพื่อดึงอัตราแลกเปลี่ยน GBP/THB
    *   ประมวลผลข้อมูล JSON ที่ได้และบันทึกเป็นไฟล์ Parquet (`conversion_rate.parquet`) ไปยัง GCS

3.  `merge_data`:
    *   อ่านไฟล์ Parquet ที่สร้างจาก 2 task แรก
    *   รวมข้อมูลธุรกรรมและอัตราแลกเปลี่ยนเข้าด้วยกัน
    *   คำนวณ `total_amount` และ `thb_amount`
    *   บันทึกผลลัพธ์สุดท้ายเป็นไฟล์ Parquet (`workshop4_output.parquet`) ไปยัง GCS

4.  `gcs_to_bigquery`:
    *   ใช้ `GCSToBigQueryOperator` เพื่อโหลดไฟล์ `workshop4_output.parquet` จาก GCS ไปยังตาราง `workshop.transaction` ใน BigQuery
    *   ใช้ `WRITE_TRUNCATE` เพื่อลบข้อมูลเก่าและเขียนทับด้วยข้อมูลใหม่ทุกครั้งที่รัน

### ลำดับการทำงานของ Task

```
[get_data_from_mysql, get_conversion_rate] >> merge_data >> gcs_to_bigquery
```

Task `get_data_from_mysql` และ `get_conversion_rate` จะทำงานพร้อมกัน (in parallel) หลังจากนั้นผลลัพธ์จะถูกส่งไปให้ `merge_data` และสุดท้าย `gcs_to_bigquery` จะทำงานเพื่อโหลดข้อมูลเข้า BigQuery

# Dashboard

ตัวอย่าง Dashboard Customer Insight ที่ดึงข้อมูลจาก BigQuery

![Alt text](images/2025-09-25_154520.png)

![Alt text](images/2025-09-25_154604.png)

Looker Studio Link (https://lookerstudio.google.com/u/2/reporting/d773b0e1-06f6-4fd3-a482-120143fd38f2/page/9GDYF)
