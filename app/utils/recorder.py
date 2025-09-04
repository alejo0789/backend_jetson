import cv2
import threading
import queue
from collections import deque
from datetime import datetime
import os
import time
from typing import Optional, Callable, Tuple, Any, Deque
import numpy as np
import uuid

class PairedVideoRecorder:
    """
    Gestiona la grabación sincronizada de dos flujos de video.
    Se activa por una alerta, guarda clips con un búfer previo y notifica
    la finalización a través de un callback, pasando el ID del evento asociado.
    """
    def __init__(self, buffer_seconds: int, road_fps: int, driver_fps: int, session_path: str,
                 fourcc: str = 'mp4v', completion_callback: Optional[Callable[[str, str, uuid.UUID], None]] = None):
        """
        Inicializa el grabador de video emparejado.
        :param completion_callback: Función a llamar cuando se guardan los clips,
                                    recibe (road_path, driver_path, event_id).
        """
        self.road_buffer: Deque[np.ndarray] = deque(maxlen=int(buffer_seconds * road_fps))
        self.driver_buffer: Deque[np.ndarray] = deque(maxlen=int(buffer_seconds * driver_fps))
        
        self.session_path = session_path
        self.road_fps = max(road_fps, 1)
        self.driver_fps = max(driver_fps, 1)
        self.fourcc = cv2.VideoWriter_fourcc(*fourcc)
        self.completion_callback = completion_callback
        
        self._lock = threading.Lock()
        self.is_recording = False
        self.frames_to_capture_config = {'road': 0, 'driver': 0}
        self.current_event_id: Optional[uuid.UUID] = None

        self.write_queue: queue.Queue = queue.Queue()
        self.is_running = True
        self.writer_thread = threading.Thread(target=self._frame_writer, daemon=True)
        self.writer_thread.start()

    def add_frame(self, stream_type: str, frame: np.ndarray) -> None:
        """Añade un frame al búfer correspondiente."""
        if not self.is_running:
            return
            
        if stream_type == 'road':
            self.road_buffer.append(frame.copy())
        elif stream_type == 'driver':
            self.driver_buffer.append(frame.copy())

        with self._lock:
            if self.is_recording:
                if self.frames_to_capture_config[stream_type] > 0:
                    # Encolar frame con su tipo para el hilo escritor
                    self.write_queue.put((stream_type, frame.copy()))
                    self.frames_to_capture_config[stream_type] -= 1
                
                # Comprobar si ambas capturas han terminado
                if self.frames_to_capture_config['road'] <= 0 and self.frames_to_capture_config['driver'] <= 0:
                    self.stop_recording()

    def trigger_recording(self, post_alert_seconds: int, trigger_reason: str, event_id: uuid.UUID) -> None:
        """
        Activa la grabación para ambos streams, asociándola a un ID de evento.
        """
        with self._lock:
            if self.is_recording:
                # Si ya está grabando (ej. dos alertas muy seguidas), simplemente extiende el tiempo.
                self.frames_to_capture_config['road'] += int(post_alert_seconds * self.road_fps)
                self.frames_to_capture_config['driver'] += int(post_alert_seconds * self.driver_fps)
                print(f"Grabación extendida para evento {self.current_event_id}.")
                return

            self.is_recording = True
            self.current_event_id = event_id
            self.frames_to_capture_config['road'] = int(post_alert_seconds * self.road_fps)
            self.frames_to_capture_config['driver'] = int(post_alert_seconds * self.driver_fps)
            
            job_details = {
                'type': 'start',
                'event_id': event_id,
                'timestamp': datetime.now().strftime("%H%M%S"),
                'trigger': trigger_reason,
                'road_buffer': list(self.road_buffer),
                'driver_buffer': list(self.driver_buffer)
            }
            self.write_queue.put(job_details)
            print(f"Grabación disparada para evento {event_id}.")

    def stop_recording(self) -> None:
        """Señaliza al hilo escritor que debe finalizar los archivos de video."""
        if not self.is_recording:
            return
        self.is_recording = False
        self.write_queue.put({'type': 'stop', 'event_id': self.current_event_id})

    def _frame_writer(self) -> None:
        """Hilo que consume la cola y escribe los frames en los archivos de video."""
        writers: Dict[str, Optional[cv2.VideoWriter]] = {'road': None, 'driver': None}
        paths: Dict[str, str] = {'road': "", 'driver': ""}
        active_event_id: Optional[uuid.UUID] = None

        while self.is_running:
            try:
                item = self.write_queue.get(timeout=1)

                if isinstance(item, dict) and 'type' in item: # Mensaje de control
                    if item['type'] == 'start':
                        active_event_id = item['event_id']
                        ts, trigger = item['timestamp'], item['trigger']
                        
                        # Iniciar escritor para carretera
                        if item['road_buffer']:
                            h, w, _ = item['road_buffer'][0].shape
                            paths['road'] = os.path.join(self.session_path, f"{ts}_ROAD_{trigger}_{str(active_event_id)[:8]}.mp4")
                            writers['road'] = cv2.VideoWriter(paths['road'], self.fourcc, self.road_fps, (w, h))
                            for frame in item['road_buffer']: writers['road'].write(frame)
                        
                        # Iniciar escritor para conductor
                        if item['driver_buffer']:
                            h, w, _ = item['driver_buffer'][0].shape
                            paths['driver'] = os.path.join(self.session_path, f"{ts}_DRIVER_{trigger}_{str(active_event_id)[:8]}.mp4")
                            writers['driver'] = cv2.VideoWriter(paths['driver'], self.fourcc, self.driver_fps, (w, h))
                            for frame in item['driver_buffer']: writers['driver'].write(frame)

                    elif item['type'] == 'stop':
                        # Finalizar y limpiar
                        if writers['road']: writers['road'].release()
                        if writers['driver']: writers['driver'].release()
                        
                        # Llamar al callback con las rutas y el ID del evento
                        if self.completion_callback and active_event_id:
                            self.completion_callback(paths['road'], paths['driver'], active_event_id)

                        # Resetear para la próxima grabación
                        writers = {'road': None, 'driver': None}
                        paths = {'road': "", 'driver': ""}
                        active_event_id = None

                elif isinstance(item, tuple): # Frame de video
                    stream_type, frame = item
                    if writers[stream_type]:
                        writers[stream_type].write(frame)

            except queue.Empty:
                continue
        
        # Asegurarse de que los escritores se liberan al salir
        if writers['road']: writers['road'].release()
        if writers['driver']: writers['driver'].release()

    def release(self) -> None:
        """Libera todos los recursos y se asegura de que el hilo escritor termine."""
        if self.is_running:
            self.is_running = False
            self.writer_thread.join(timeout=2)