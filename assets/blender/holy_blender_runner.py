# Holy Render embedded Blender driver
# Compatible with Blender 3.6+, 4.x, and 5.x (headless background mode)

import json
import os
import sys
import time
import traceback

import bpy


def parse_args():
    argv = sys.argv
    if "--" in argv:
        argv = argv[argv.index("--") + 1 :]
    else:
        argv = []
    out = {}
    i = 0
    while i < len(argv):
        tok = argv[i]
        if tok.startswith("--"):
            key = tok[2:].replace("-", "_")
            if i + 1 < len(argv) and not argv[i + 1].startswith("--"):
                out[key] = argv[i + 1]
                i += 2
            else:
                out[key] = "true"
                i += 1
        else:
            i += 1
    return out


def configure_cycles_device(preference: str) -> str:
    scene = bpy.context.scene
    if scene.render.engine != "CYCLES":
        return scene.render.engine

    pref = (preference or "auto").lower()
    if pref == "cpu":
        scene.cycles.device = "CPU"
        return "CPU"

    try:
        cycles_addon = bpy.context.preferences.addons.get("cycles")
        if cycles_addon is None:
            scene.cycles.device = "CPU"
            return "CPU"
        cprefs = cycles_addon.preferences

        backend_order = ["OPTIX", "CUDA", "HIP", "ONEAPI", "METAL"]
        if pref in ("optix", "cuda", "hip", "oneapi", "metal"):
            backend_order = [pref.upper()] + [b for b in backend_order if b != pref.upper()]

        for backend in backend_order:
            try:
                cprefs.compute_device_type = backend
                if hasattr(cprefs, "refresh_devices"):
                    cprefs.refresh_devices()
                else:
                    cprefs.get_devices()

                gpu_enabled = 0
                for dev in cprefs.devices:
                    if dev.type == backend:
                        dev.use = True
                        gpu_enabled += 1
                    else:
                        # Avoid stalling fast GPU with slow CPU tiles
                        dev.use = False

                if gpu_enabled > 0:
                    scene.cycles.device = "GPU"
                    return f"{backend}({gpu_enabled})"
            except Exception:
                continue
    except Exception:
        pass

    scene.cycles.device = "CPU"
    return "CPU"


def collect_external_files():
    paths = set()
    try:
        for img in bpy.data.images:
            if img.packed_file is None and img.filepath:
                abspath = bpy.path.abspath(img.filepath)
                if os.path.isfile(abspath):
                    paths.add(os.path.normpath(abspath))
        for lib in bpy.data.libraries:
            if lib.filepath:
                abspath = bpy.path.abspath(lib.filepath)
                if os.path.isfile(abspath):
                    paths.add(os.path.normpath(abspath))
        for font in bpy.data.fonts:
            if font.packed_file is None and font.filepath and font.filepath != "<builtin>":
                abspath = bpy.path.abspath(font.filepath)
                if os.path.isfile(abspath):
                    paths.add(os.path.normpath(abspath))
        for cache in getattr(bpy.data, "cache_files", []):
            if cache.filepath:
                abspath = bpy.path.abspath(cache.filepath)
                if os.path.isfile(abspath):
                    paths.add(os.path.normpath(abspath))
        for vol in getattr(bpy.data, "volumes", []):
            if vol.filepath:
                abspath = bpy.path.abspath(vol.filepath)
                if os.path.isfile(abspath):
                    paths.add(os.path.normpath(abspath))
    except Exception:
        pass
    return sorted(paths)


def cmd_probe():
    scene = bpy.context.scene
    render = scene.render
    scale = render.resolution_percentage / 100.0
    eff_w = max(1, int(render.resolution_x * scale))
    eff_h = max(1, int(render.resolution_y * scale))

    samples = 64
    use_denoising = False
    if render.engine == "CYCLES":
        samples = int(getattr(scene.cycles, "samples", 128))
        use_denoising = bool(getattr(scene.cycles, "use_denoising", False))
    elif hasattr(scene, "eevee"):
        samples = int(getattr(scene.eevee, "taa_render_samples", 64))

    info = {
        "blender_version": ".".join(str(x) for x in bpy.app.version),
        "file_version": ".".join(str(x) for x in bpy.data.version),
        "scene_name": scene.name,
        "engine": render.engine,
        "frame_start": int(scene.frame_start),
        "frame_end": int(scene.frame_end),
        "frame_step": int(scene.frame_step),
        "frame_current": int(scene.frame_current),
        "resolution_x": int(render.resolution_x),
        "resolution_y": int(render.resolution_y),
        "resolution_percentage": int(render.resolution_percentage),
        "effective_width": eff_w,
        "effective_height": eff_h,
        "samples": samples,
        "use_denoising": use_denoising,
        "file_format": str(render.image_settings.file_format),
        "fps": int(render.fps),
        "external_files": collect_external_files(),
    }
    print("HOLY_PROBE " + json.dumps(info), flush=True)


def cmd_pack(args):
    out_path = args["output"]
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    packed_ok = True
    warnings = []
    try:
        bpy.ops.file.pack_all()
    except Exception as exc:
        packed_ok = False
        warnings.append(str(exc))

    bpy.ops.wm.save_as_mainfile(filepath=out_path, copy=True, compress=True)
    result = {
        "output": out_path,
        "packed_ok": packed_ok,
        "warnings": warnings,
        "size_bytes": os.path.getsize(out_path) if os.path.isfile(out_path) else 0,
    }
    print("HOLY_PACK " + json.dumps(result), flush=True)


def normalize_blender_format(fmt: str) -> str:
    m = {
        "JPG": "JPEG",
        "JPEG": "JPEG",
        "TIF": "TIFF",
        "TIFF": "TIFF",
        "EXR": "OPEN_EXR",
        "OPEN_EXR": "OPEN_EXR",
        "OPEN_EXR_MULTILAYER": "OPEN_EXR_MULTILAYER",
        "PNG": "PNG",
        "BMP": "BMP",
        "WEBP": "WEBP",
    }
    return m.get(fmt.strip().upper(), fmt.strip().upper())


def cmd_render(args):
    t0 = time.monotonic()
    scene = bpy.context.scene
    render = scene.render

    mode = args.get("mode", "frame")
    frame = int(args.get("frame", scene.frame_current))
    output_path = os.path.abspath(args["output"])
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    device_used = configure_cycles_device(args.get("device", "auto"))

    if "samples" in args and render.engine == "CYCLES":
        scene.cycles.samples = max(1, int(args["samples"]))
    if "seed" in args and render.engine == "CYCLES":
        scene.cycles.seed = int(args["seed"])

    if "res_x" in args or "res_y" in args:
        # CLI overrides are final pixel dimensions. Keep the effective size of an unspecified axis.
        percent = render.resolution_percentage
        width = int(args.get("res_x", render.resolution_x * percent // 100))
        height = int(args.get("res_y", render.resolution_y * percent // 100))
        render.resolution_percentage = 100
        render.resolution_x, render.resolution_y = width, height
        if (render.resolution_x, render.resolution_y) != (width, height):
            raise ValueError(f"Blender cannot render the requested size {width}x{height}")
    if "res_pct" in args:
        render.resolution_percentage = int(args["res_pct"])

    render.use_file_extension = False
    render.filepath = output_path

    if mode == "tile":
        render.use_border = True
        render.use_crop_to_border = True
        render.border_min_x = float(args["min_x"])
        render.border_max_x = float(args["max_x"])
        render.border_min_y = float(args["min_y"])
        render.border_max_y = float(args["max_y"])
        # Disable per-tile OIDN denoising so individual tile borders never exhibit seam lines
        if render.engine == "CYCLES":
            scene.cycles.use_denoising = False
        render.image_settings.file_format = "PNG"
        render.image_settings.color_mode = "RGBA"
        render.image_settings.color_depth = "8"
        render.image_settings.compression = 15
    elif mode == "samples":
        render.use_border = False
        render.use_crop_to_border = False
        if render.engine == "CYCLES":
            scene.cycles.use_adaptive_sampling = False
            scene.cycles.use_denoising = False
        render.image_settings.file_format = "OPEN_EXR"
        render.image_settings.color_mode = "RGBA"
        render.image_settings.color_depth = "32"
        render.image_settings.exr_codec = "ZIP"
    else:
        render.use_border = False
        render.use_crop_to_border = False
        fmt = args.get("format")
        if fmt:
            render.image_settings.file_format = normalize_blender_format(fmt)
        elif render.image_settings.file_format in ("FFMPEG", "AVI_JPEG", "AVI_RAW"):
            # Individual frames should be lossless images; coordinator assembles video
            render.image_settings.file_format = "PNG"

    scene.frame_set(frame)
    bpy.ops.render.render(write_still=True)

    elapsed = time.monotonic() - t0
    actual_path = output_path
    if not os.path.isfile(actual_path):
        # Fallback if Blender appended an extension despite use_file_extension = False
        for ext in (".png", ".exr", ".jpg", ".jpeg", ".tif", ".tiff"):
            if os.path.isfile(output_path + ext):
                actual_path = output_path + ext
                break

    scale = render.resolution_percentage / 100.0
    result = {
        "mode": mode,
        "frame": frame,
        "output": actual_path,
        "device": device_used,
        "elapsed_secs": round(elapsed, 3),
        "full_width": max(1, int(render.resolution_x * scale)),
        "full_height": max(1, int(render.resolution_y * scale)),
        "size_bytes": os.path.getsize(actual_path) if os.path.isfile(actual_path) else 0,
    }
    print("HOLY_RENDER_DONE " + json.dumps(result), flush=True)


def cmd_finalize_exr(args):
    t0 = time.monotonic()
    in_exr = os.path.abspath(args["input"])
    out_path = os.path.abspath(args["output"])
    fmt = normalize_blender_format(args.get("format", "PNG"))
    denoise = args.get("denoise", "false").lower() == "true"

    scene = bpy.context.scene
    img = bpy.data.images.load(in_exr, check_existing=False)
    scene.render.image_settings.file_format = fmt
    if not denoise:
        # Float EXRs load as scene-linear. save_render applies this scene's view transform.
        img.save_render(out_path, scene=scene)
        print("HOLY_FINALIZE_DONE " + json.dumps({"output": out_path}), flush=True)
        return

    if hasattr(scene, "compositing_node_group"):
        tree = bpy.data.node_groups.new("Holy Render", "CompositorNodeTree")
        scene.compositing_node_group = tree
        tree.interface.new_socket(name="Image", in_out="OUTPUT", socket_type="NodeSocketColor")
        comp_node = tree.nodes.new(type="NodeGroupOutput")
    else:
        scene.use_nodes = True
        tree = scene.node_tree
        tree.nodes.clear()
        comp_node = tree.nodes.new(type="CompositorNodeComposite")

    img_node = tree.nodes.new(type="CompositorNodeImage")
    img_node.image = img

    dn_node = tree.nodes.new(type="CompositorNodeDenoise")
    tree.links.new(img_node.outputs["Image"], dn_node.inputs["Image"])
    tree.links.new(dn_node.outputs["Image"], comp_node.inputs["Image"])

    scene.render.resolution_x = img.size[0]
    scene.render.resolution_y = img.size[1]
    scene.render.resolution_percentage = 100
    scene.render.use_border = False
    scene.render.use_file_extension = False
    scene.render.image_settings.file_format = fmt
    scene.render.filepath = out_path

    # Render only the compositor by using Workbench with 1 sample on empty view layer
    scene.render.engine = "BLENDER_WORKBENCH"
    bpy.ops.render.render(write_still=True)

    elapsed = time.monotonic() - t0
    print(
        "HOLY_FINALIZE_DONE "
        + json.dumps({"output": out_path, "elapsed_secs": round(elapsed, 3)}),
        flush=True,
    )


def main():
    args = parse_args()
    action = args.get("action", "probe")
    try:
        if action == "probe":
            cmd_probe()
        elif action == "pack":
            cmd_pack(args)
        elif action == "render":
            cmd_render(args)
        elif action == "finalize_exr":
            cmd_finalize_exr(args)
        else:
            raise ValueError(f"Unknown holy_blender_runner action: {action}")
    except Exception as exc:
        err = {"error": str(exc), "traceback": traceback.format_exc()}
        print("HOLY_ERROR " + json.dumps(err), file=sys.stderr, flush=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
