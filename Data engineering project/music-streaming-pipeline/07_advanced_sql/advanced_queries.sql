-- Advanced SQL Queries: Joins, Subqueries, Window Functions

-- Assume we have the same schema as in 06_sql_basics

-- 1. INNER JOIN with multiple tables
SELECT s.first_name, s.last_name, c.course_name, c.department, e.grade, e.semester, e.year
FROM students s
INNER JOIN enrollments e ON s.student_id = e.student_id
INNER JOIN courses c ON e.course_id = c.course_id
ORDER BY s.last_name, c.course_name;

-- 2. LEFT JOIN to find students not enrolled in any course
SELECT s.first_name, s.last_name, s.major
FROM students s
LEFT JOIN enrollments e ON s.student_id = e.student_id
WHERE e.enrollment_id IS NULL;

-- 3. Subquery in SELECT clause
SELECT first_name, last_name, gpa,
       (SELECT AVG(gpa) FROM students) as overall_avg_gpa
FROM students;

-- 4. Subquery in WHERE clause (students with above average GPA)
SELECT first_name, last_name, gpa
FROM students
WHERE gpa > (SELECT AVG(gpa) FROM students);

-- 5. Correlated subquery
SELECT s.first_name, s.last_name, s.gpa
FROM students s
WHERE s.gpa > (
    SELECT AVG(s2.gpa)
    FROM students s2
    WHERE s2.major = s.major
);

-- 6. EXISTS subquery
SELECT c.course_name, c.instructor
FROM courses c
WHERE EXISTS (
    SELECT 1
    FROM enrollments e
    WHERE e.course_id = c.course_id AND e.grade = 'A'
);

-- 7. Window Functions: ROW_NUMBER
SELECT first_name, last_name, major, gpa,
       ROW_NUMBER() OVER (ORDER BY gpa DESC) as rank_overall
FROM students;

-- 8. Window Functions: RANK and DENSE_RANK
SELECT first_name, last_name, major, gpa,
       RANK() OVER (ORDER BY gpa DESC) as rank_overall,
       DENSE_RANK() OVER (ORDER BY gpa DESC) as dense_rank_overall
FROM students;

-- 9. Window Functions: PARTITION BY
SELECT first_name, last_name, major, gpa,
       RANK() OVER (PARTITION BY major ORDER BY gpa DESC) as rank_in_major
FROM students;

-- 10. Window Functions: Running totals and moving averages
-- First, let's add some sample data for demonstration
-- Assuming we have enrollment counts per course

SELECT c.course_name,
       COUNT(e.student_id) as enrollment_count,
       SUM(COUNT(e.student_id)) OVER (ORDER BY c.course_id) as running_total,
       AVG(COUNT(e.student_id)) OVER (ORDER BY c.course_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) as moving_avg
FROM courses c
LEFT JOIN enrollments e ON c.course_id = e.course_id
GROUP BY c.course_id, c.course_name
ORDER BY c.course_id;

-- 11. Complex query with multiple joins and window functions
SELECT s.first_name, s.last_name, c.course_name, e.grade,
       AVG(s.gpa) OVER (PARTITION BY c.department) as dept_avg_gpa,
       COUNT(*) OVER (PARTITION BY c.course_id) as course_enrollment,
       RANK() OVER (PARTITION BY c.course_id ORDER BY s.gpa DESC) as rank_in_course
FROM students s
JOIN enrollments e ON s.student_id = e.student_id
JOIN courses c ON e.course_id = c.course_id
ORDER BY c.department, c.course_name, s.last_name;

-- 12. Business reporting scenario: Student performance report
SELECT s.major,
       c.course_name,
       COUNT(*) as enrolled_students,
       AVG(CASE WHEN e.grade IN ('A', 'A-', 'B+') THEN 1 ELSE 0 END) * 100 as good_grade_percentage,
       SUM(CASE WHEN e.grade = 'A' THEN 1 ELSE 0 END) as a_grades
FROM students s
JOIN enrollments e ON s.student_id = e.student_id
JOIN courses c ON e.course_id = c.course_id
GROUP BY s.major, c.course_name
ORDER BY s.major, good_grade_percentage DESC;