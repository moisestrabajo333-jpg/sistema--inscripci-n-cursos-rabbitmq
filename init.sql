CREATE TABLE cursos (
    id SERIAL PRIMARY KEY,
    nombre VARCHAR(100) NOT NULL,
    cupos_disponibles INT NOT NULL CHECK (cupos_disponibles >= 0)
);

CREATE TABLE inscripciones (
    id UUID PRIMARY KEY,
    curso_id INT NOT NULL REFERENCES cursos(id),
    codigo_estudiante VARCHAR(20) NOT NULL,
    fecha_registro TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

INSERT INTO cursos (nombre, cupos_disponibles) VALUES
('Inteligencia Artificial Aplicada', 5),
('Computacion en la Nube', 3),
('Seguridad Informatica', 0);
