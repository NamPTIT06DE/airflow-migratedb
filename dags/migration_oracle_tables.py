"""Danh sách bảng Oracle dùng chung khi tạo chunk và chạy worker nhiều bảng."""

# Sửa danh sách này khi muốn migrate thêm hoặc bớt bảng.
ORACLE_TABLES = [
    "IMAGES",
    # "IMAGES_TEST_1M",
]
