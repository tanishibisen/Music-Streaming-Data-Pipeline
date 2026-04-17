-- Basic SQL Queries

-- 1. SELECT all students
SELECT * FROM students;

-- 2. SELECT specific columns with WHERE clause
SELECT first_name, last_name, major FROM students WHERE gpa > 3.5;

-- 3. SELECT with ORDER BY
SELECT first_name, last_name, gpa FROM students ORDER BY gpa DESC;

-- 4. SELECT with GROUP BY and aggregate functions
SELECT major, COUNT(*) as student_count, AVG(gpa) as avg_gpa
FROM students
GROUP BY major;

-- 5. SELECT with JOIN
SELECT s.first_name, s.last_name, c.course_name, e.grade
FROM students s
JOIN enrollments e ON s.student_id = e.student_id
JOIN courses c ON e.course_id = c.course_id;

-- 6. SELECT with WHERE and ORDER BY
SELECT first_name, last_name, enrollment_date
FROM students
WHERE major = 'Computer Science'
ORDER BY enrollment_date;

-- 7. SELECT with GROUP BY and HAVING
SELECT major, AVG(gpa) as avg_gpa
FROM students
GROUP BY major
HAVING AVG(gpa) > 3.5;

-- 8. SELECT with subquery (simple)
SELECT first_name, last_name
FROM students
WHERE gpa > (SELECT AVG(gpa) FROM students);