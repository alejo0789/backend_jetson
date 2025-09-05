import cv2
import numpy as np
import time
import uuid
import threading ### <<< CAMBIO AQUÍ >>>
from queue import Queue
from typing import List, Dict, Any, Tuple, Optional

import config
from app.utils.drawing import plot_one_box

# ... (El resto del código de LaneProcessor, proximity_analysis, draw_visual_output permanece igual) ...
class LaneProcessor:
    def __init__(self) -> None:
        self.left_line_avg: Optional[np.ndarray] = None
        self.right_line_avg: Optional[np.ndarray] = None
        self.lane_top_y_limit: Optional[int] = None
    def process_frame(self, image: np.ndarray) -> Tuple[np.ndarray, np.ndarray]:
        height, width = image.shape[:2]
        gray_image = cv2.cvtColor(image, cv2.COLOR_BGR2GRAY)
        blurred_image = cv2.GaussianBlur(gray_image, (5, 5), 0)
        canny_image = cv2.Canny(blurred_image, 50, 150)
        roi_vertices_ratios = config.ROAD_MONITORING["LANE_ROI_VERTICES_RATIOS"]
        roi_vertices = np.array([[(int(width * p[0]), int(height * p[1])) for p in roi_vertices_ratios[0]]], np.int32)
        self.lane_top_y_limit = int(height * np.min([p[1] for p in roi_vertices_ratios[0]]))
        masked_canny = self._region_of_interest(canny_image, roi_vertices)
        lines = cv2.HoughLinesP(masked_canny, rho=2, theta=np.pi/180, threshold=50, lines=np.array([]), minLineLength=40, maxLineGap=100)
        line_image, lane_poly_vertices = self._draw_and_get_lane_poly(image, lines, self.lane_top_y_limit)
        return cv2.addWeighted(image, 0.8, line_image, 1.0, 0.0), lane_poly_vertices
    def _region_of_interest(self, img: np.ndarray, vertices: np.ndarray) -> np.ndarray:
        mask = np.zeros_like(img)
        cv2.fillPoly(mask, vertices, 255)
        return cv2.bitwise_and(img, mask)
    def _draw_and_get_lane_poly(self, img: np.ndarray, lines: Optional[np.ndarray], lane_top_y_limit: int) -> Tuple[np.ndarray, np.ndarray]:
        line_img = np.zeros((img.shape[0], img.shape[1], 3), dtype=np.uint8)
        left_fit, right_fit = [], []
        if lines is not None:
            for line in lines:
                for x1, y1, x2, y2 in line:
                    if x1 == x2: continue
                    params = np.polyfit((x1, x2), (y1, y2), 1)
                    if params[0] < -0.5: left_fit.append(params)
                    elif params[0] > 0.5: right_fit.append(params)
        def make_coords(image, line_params, top_y_limit):
            slope, intercept = line_params
            y1, y2 = image.shape[0], top_y_limit
            x1, x2 = int((y1 - intercept) / slope), int((y2 - intercept) / slope)
            return np.array([np.clip(x1, 0, image.shape[1]), y1, np.clip(x2, 0, image.shape[1]), y2])
        left_line, right_line = self.left_line_avg, self.right_line_avg
        lane_alpha = config.ROAD_MONITORING["LANE_ALPHA"]
        line_thickness = 3
        if len(left_fit) > 0:
            left_fit_avg = np.average(left_fit, axis=0)
            current_left_line = make_coords(img, left_fit_avg, lane_top_y_limit)
            if self.left_line_avg is not None:
                self.left_line_avg = lane_alpha * current_left_line + (1 - lane_alpha) * self.left_line_avg
            else:
                self.left_line_avg = current_left_line
            left_line = self.left_line_avg.astype(int)
            cv2.line(line_img, (left_line[0], left_line[1]), (left_line[2], left_line[3]), [0, 255, 0], line_thickness)
        if len(right_fit) > 0:
            right_fit_avg = np.average(right_fit, axis=0)
            current_right_line = make_coords(img, right_fit_avg, lane_top_y_limit)
            if self.right_line_avg is not None:
                self.right_line_avg = lane_alpha * current_right_line + (1 - lane_alpha) * self.right_line_avg
            else:
                self.right_line_avg = current_right_line
            right_line = self.right_line_avg.astype(int)
            cv2.line(line_img, (right_line[0], right_line[1]), (right_line[2], right_line[3]), [0, 255, 0], line_thickness)
        poly_vertices = np.array([])
        if left_line is not None and right_line is not None:
            poly_vertices = np.array([(left_line[0], left_line[1]), (left_line[2], left_line[3]), (right_line[2], right_line[3]), (right_line[0], right_line[1])], np.int32)
        return line_img, poly_vertices

def proximity_analysis(boxes: np.ndarray, scores: np.ndarray, class_ids: np.ndarray, lane_poly: np.ndarray, frame_height: int) -> List[Dict[str, Any]]:
    alerts = []
    danger_y = frame_height * config.ROAD_MONITORING["DANGER_ZONE_Y_RATIO"]
    precaution_y = frame_height * config.ROAD_MONITORING["PRECAUTION_ZONE_Y_RATIO"]
    for i in range(len(boxes)):
        box = boxes[i]
        bottom_center_x, bottom_y = int((box[0] + box[2]) / 2), int(box[3])
        alert_level, color = None, (0, 255, 0)
        if lane_poly.size > 0 and cv2.pointPolygonTest(lane_poly, (bottom_center_x, bottom_y), False) >= 0:
            if bottom_y > danger_y:
                alert_level, color = "DANGER", (0, 0, 255)
            elif bottom_y > precaution_y:
                alert_level, color = "PRECAUTION", (0, 255, 255)
        label = f"{config.COCO_CATEGORIES[class_ids[i]]}:{scores[i]:.2f}"
        if alert_level: label += f" - {alert_level}"
        alerts.append({'box': box, 'label': label, 'color': color, 'alert': alert_level, 'class_name': config.COCO_CATEGORIES[class_ids[i]]})
    return alerts

def draw_visual_output(frame: np.ndarray, alerts: List[Dict], lane_poly: np.ndarray, fps: float, infer_fps: float) -> np.ndarray:
    height, width, _ = frame.shape
    if lane_poly.size > 0:
        overlay = frame.copy()
        cv2.fillPoly(overlay, [lane_poly], (0, 255, 255))
        cv2.addWeighted(overlay, 0.2, frame, 0.8, 0, frame)
    danger_y = int(height * config.ROAD_MONITORING["DANGER_ZONE_Y_RATIO"])
    precaution_y = int(height * config.ROAD_MONITORING["PRECAUTION_ZONE_Y_RATIO"])
    cv2.line(frame, (0, precaution_y), (width, precaution_y), (255, 255, 0), 1, cv2.LINE_AA)
    cv2.line(frame, (0, danger_y), (width, danger_y), (255, 0, 255), 1, cv2.LINE_AA)
    cv2.putText(frame, 'Zona de Precaucion', (10, precaution_y - 5), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (255, 255, 0), 1)
    cv2.putText(frame, 'Zona de Peligro', (10, danger_y - 5), cv2.FONT_HERSHEY_SIMPLEX, 0.5, (255, 0, 255), 1)
    for alert in alerts:
        plot_one_box(alert['box'], frame, color=alert['color'], label=alert['label'])
    cv2.putText(frame, f"Infer: {infer_fps:.2f} FPS", (width - 200, 30), cv2.FONT_HERSHEY_SIMPLEX, 0.8, (20, 20, 245), 2)
    cv2.putText(frame, f"Total: {fps:.2f} FPS", (width - 200, 60), cv2.FONT_HERSHEY_SIMPLEX, 0.8, (20, 245, 20), 2)
    return frame

def run_road_monitoring(
    model: 'TensorRTModel',
    source_type: str,
    source_path: str,
    device_id: int,
    mode: str,
    alert_queue: Queue,
    recorder: 'PairedVideoRecorder'
) -> None:
    lane_processor = LaneProcessor()
    cap = cv2.VideoCapture(device_id if source_type == 'webcam' else source_path)
    if not cap.isOpened():
        print(f"ERROR: No se pudo abrir la fuente de video de carretera: {source_path or device_id}")
        return

    prev_frame_time = time.time()
    main_thread = next((t for t in threading.enumerate() if t.name == 'MainThread'), None)
    
    ### <<< CAMBIO AQUÍ: Se usa el atributo del hilo principal para controlar el bucle >>>
    while getattr(main_thread, "is_running", True):
        ret, frame = cap.read()
        if not ret:
            if source_type == 'video':
                cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                continue
            break
        
        if source_type == 'video':
            frame = cv2.resize(frame, config.ROAD_MONITORING["STANDARD_FRAME_SIZE"])

        boxes, scores, class_ids, infer_time = model.infer(frame, config.ROAD_MONITORING["CONF_THRESH"], config.ROAD_MONITORING["IOU_THRESHOLD"])
        frame_with_lanes, lane_poly = lane_processor.process_frame(frame.copy())
        alerts = proximity_analysis(boxes, scores, class_ids, lane_poly, frame.shape[0])
        total_time = time.time() - prev_frame_time
        prev_frame_time = time.time()
        output_frame = draw_visual_output(frame_with_lanes, alerts, lane_poly, 1/total_time if total_time > 0 else 0, 1/infer_time if infer_time > 0 else 0)
        recorder.add_frame('road', output_frame)

        if any(a.get('alert') == "DANGER" for a in alerts):
            event_id = uuid.uuid4()
            recorder.trigger_recording(config.VIDEO_SAVING["POST_ALERT_DURATION_S"], "ROAD_DANGER", event_id)
            for alert in alerts:
                if alert.get('alert') == "DANGER":
                    alert_details = {
                        "event_id": event_id, "type": "Proximidad", "subtype": "Vehiculo en carril",
                        "level": "CRITICAL", "message": f"Vehículo ({alert['class_name']}) detectado en zona de peligro."
                    }
                    alert_queue.put(alert_details)
                    break
        if mode == 'visual':
            cv2.imshow("Monitoreo de Carretera", output_frame)
            if cv2.waitKey(1) & 0xFF == ord('q'):
                if main_thread: setattr(main_thread, 'is_running', False)
                break
    
    cap.release()
    if mode == 'visual':
        cv2.destroyAllWindows()
    print("Monitoreo de Carretera finalizado.")
