# Exercise: Data Processing with Pandas or PySpark (Advanced Python)

## 🎯 Mục tiêu học tập

* Hiểu và áp dụng quy trình xử lý dữ liệu chuyên nghiệp: từ đọc dữ liệu → phân tích khám phá (EDA) → làm sạch → biến đổi → xuất kết quả.
* Làm việc với dữ liệu lớn sử dụng **PySpark**, hoặc dùng **Pandas** cho tập dữ liệu nhỏ hơn.
* Nắm vững các thao tác cơ bản của kỹ sư dữ liệu: phát hiện null, khử trùng lặp, chuẩn hoá schema, join dữ liệu, và lưu trữ kết quả tối ưu.

---

## 📂 Dataset

Sử dụng Meta Kaggle Datasets (các tệp CSV từ Kaggle):

* `Datasets.csv` - thông tin về datasets
* `Competitions.csv` - thông tin về competitions
* `Users.csv` - thông tin về user accounts
* (Có thể chọn thêm `Kernel.csv`, `Tags.csv` nếu muốn mở rộng)

---

## 📝 Yêu cầu bài tập

1.  **Data Reading**
    * Đọc dữ liệu từ các file CSV Meta Kaggle bằng **PySpark**.
    * Kiểm tra schema, số dòng, và 5 bản ghi mẫu.
2.  **Exploratory Data Analysis (EDA)**
    * Thống kê số lượng dataset theo owner.
    * Phân tích competitions theo năm hoặc trạng thái (active/inactive).
    * Khám phá phân phối của user tiers (nếu có).
    * Viết nhận xét ngắn về insight rút ra từ EDA.
3.  **Handling Missing Data**
    * Thống kê số lượng giá trị null theo từng cột.
    * Xác định chiến lược xử lý:
        * **Drop** (khi cột ID hoặc thông tin quan trọng bị thiếu).
        * **Impute** (điền giá trị mặc định cho text/numeric).
        * **Flag** (tạo cột đánh dấu dữ liệu bị thiếu).
4.  **Removing Duplicates**
    * Xác định khóa chính (id, \*\_id).
    * Xóa bản ghi trùng lặp.
    * Kiểm chứng số lượng trước/sau khi khử trùng lặp.
5.  **Transformations**
    * Chuẩn hoá cột ngày/giờ về timestamp/date.
    * Chuẩn hóa tags: split/explode list tag thành dòng riêng.
    * Join dữ liệu: enrich datasets với thông tin từ users.
    * Xây dựng các KPI cơ bản:
        * Số lượng datasets per owner.
        * Số lượng competitions per year.
        * Top 20 tags phổ biến nhất.
6.  **Persisting Results**
    * Lưu kết quả ra **Parquet** (ưu tiên) hoặc CSV.
    * Giải thích vì sao Parquet phù hợp cho phân tích dữ liệu lớn.
7.  **Summary & Reporting**
    * Tổng hợp lại pipeline đã thực hiện.
    * Giải thích ý nghĩa và giá trị thực tiễn của từng bước.

---

## 📌 Hướng dẫn nộp bài

* Một notebook Jupyter (`.ipynb`) hoặc script (`.py`) đầy đủ.
* Báo cáo ngắn (`.md` hoặc `.pdf`) tóm tắt:
    * Các bước xử lý
    * Kết quả chính (kèm hình minh hoạ nếu có)
    * Ý nghĩa nghiệp vụ/kỹ thuật của từng bước

---

## 💡 Gợi ý nâng cao (không bắt buộc)

* Trực quan hoá KPI với Matplotlib/Seaborn (vd: biểu đồ datasets theo năm, top tags).
* Thử nghiệm partitioning/bucketing trong Spark để tối ưu hiệu năng.
* Viết kiểm thử dữ liệu (Data Quality Tests) bằng Great Expectations hoặc PySpark assertions.

---

## 📝 Rubric – Exercise 2: Data Processing with Pandas or PySpark

**📊 Thang điểm tổng: 100 điểm**

### 1. Data Reading & Schema Validation (15 điểm)

* [5đ] Đọc dữ liệu từ Kaggle Meta đúng định dạng (CSV).
* [5đ] Hiển thị schema, số dòng, và 5 bản ghi mẫu từ mỗi bảng.
* [5đ] Giải thích tại sao việc kiểm tra schema và sample data quan trọng.

### 2. Exploratory Data Analysis (EDA) (20 điểm)

* [5đ] Thống kê số lượng datasets theo owner.
* [5đ] Phân tích competitions theo năm hoặc trạng thái.
* [5đ] Khám phá phân phối user tiers hoặc các đặc trưng tương tự.
* [5đ] Có nhận xét/insight rút ra từ EDA.

### 3. Handling Missing Data (15 điểm)

* [5đ] Thống kê null per column.
* [5đ] Áp dụng ít nhất 2 chiến lược xử lý (drop / impute / flag).
* [5đ] Giải thích tại sao chọn chiến lược đó.

### 4. Removing Duplicates (10 điểm)

* [5đ] Xác định đúng khóa chính (id hoặc \*\_id).
* [5đ] Loại bỏ bản ghi trùng lặp và báo cáo kết quả.

### 5. Transformations (25 điểm)

* [5đ] Chuẩn hóa cột ngày/giờ về kiểu timestamp/date.
* [5đ] Chuẩn hóa tags (explode tags thành dòng riêng).
* [5đ] Join datasets ↔ users thành công.
* [5đ] Xây dựng KPI: datasets per owner, competitions per year.
* [5đ] Xây dựng KPI: top 20 tags phổ biến.

### 6. Persisting Results (5 điểm)

* [5đ] Lưu kết quả ra Parquet và giải thích vì sao Parquet phù hợp.

### 7. Summary & Reporting (10 điểm)

* [5đ] Có phần tổng kết pipeline đã thực hiện.
* [5đ] Giải thích giá trị nghiệp vụ/kỹ thuật của từng bước.

---

## 🎯 Thang đánh giá

* **Xuất sắc (90–100 điểm):** Hoàn thành toàn bộ yêu cầu, có phân tích sâu, giải thích rõ ràng, trình bày chuyên nghiệp.
* **Tốt (75–89 điểm):** Hoàn thành hầu hết yêu cầu, có thiếu một số phân tích/giải thích, kết quả vẫn logic.
* **Đạt (60–74 điểm):** Hoàn thành tối thiểu các bước chính (đọc dữ liệu, EDA, xử lý null, lưu kết quả), thiếu nhiều phân tích nâng cao.
* **Chưa đạt (<60 điểm):** Bỏ qua nhiều bước quan trọng, code khó chạy hoặc báo cáo sơ sài.