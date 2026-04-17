-- Student Database Schema

CREATE TABLE students (
    student_id INTEGER PRIMARY KEY,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    email TEXT UNIQUE,
    date_of_birth DATE,
    enrollment_date DATE DEFAULT CURRENT_DATE,
    major TEXT,
    gpa REAL CHECK (gpa >= 0.0 AND gpa <= 4.0)
);

CREATE TABLE courses (
    course_id INTEGER PRIMARY KEY,
    course_name TEXT NOT NULL,
    department TEXT,
    credits INTEGER CHECK (credits > 0),
    instructor TEXT
);

CREATE TABLE enrollments (
    enrollment_id INTEGER PRIMARY KEY,
    student_id INTEGER,
    course_id INTEGER,
    semester TEXT,
    year INTEGER,
    grade TEXT,
    FOREIGN KEY (student_id) REFERENCES students(student_id),
    FOREIGN KEY (course_id) REFERENCES courses(course_id)
);

-- Insert sample data
INSERT INTO students (first_name, last_name, email, date_of_birth, major, gpa) VALUES
('John', 'Doe', 'john.doe@email.com', '2000-05-15', 'Computer Science', 3.5),
('Jane', 'Smith', 'jane.smith@email.com', '1999-08-22', 'Mathematics', 3.8),
('Bob', 'Johnson', 'bob.johnson@email.com', '2001-03-10', 'Physics', 3.2),
('Alice', 'Williams', 'alice.williams@email.com', '2000-11-30', 'Chemistry', 3.9);

INSERT INTO courses (course_name, department, credits, instructor) VALUES
('Introduction to Programming', 'Computer Science', 3, 'Dr. Brown'),
('Calculus I', 'Mathematics', 4, 'Dr. Green'),
('Physics 101', 'Physics', 4, 'Dr. White'),
('Organic Chemistry', 'Chemistry', 3, 'Dr. Black');

INSERT INTO enrollments (student_id, course_id, semester, year, grade) VALUES
(1, 1, 'Fall', 2023, 'A'),
(1, 2, 'Fall', 2023, 'B+'),
(2, 2, 'Fall', 2023, 'A-'),
(2, 4, 'Spring', 2024, 'A'),
(3, 3, 'Fall', 2023, 'B'),
(4, 4, 'Spring', 2024, 'A+');